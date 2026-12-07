package core

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
)

// TestRefreshRacesTheTeardown reads the VMs' groups while an end removes its slot, clean under -race
func TestRefreshRacesTheTeardown(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	// a reading that takes no rig lock, so nothing but the core's own locks orders the two
	r.core.d.Host = quietHost{}
	done := make(chan struct{})
	var once sync.Once
	r.mu.Lock()
	r.onStep = func(name string) {
		if name != "remove scope" {
			return
		}
		once.Do(func() {
			started, now := make(chan struct{}), r.clock()
			go func() {
				close(started)
				r.core.refresh(now)
				close(done)
			}()
			<-started
			// the refresh reads the slot while the teardown goes on, nothing orders the two
			time.Sleep(20 * time.Millisecond)
		})
	}
	r.mu.Unlock()
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err != nil {
		t.Fatal(err)
	}
	<-done
}

// quietHost reads a fixed host and logs nothing
type quietHost struct{}

func (quietHost) Read() (admit.Reading, error) {
	return admit.Reading{TotalMiB: 15958, MemAvailableMiB: 12000}, nil
}

// TestATickWhosePauseFailedResumes resumes a VMM whose re-pause errored, as the pause may have taken
func TestATickWhosePauseFailedResumes(t *testing.T) {
	r := newRig(t)
	rec := pausedVM(t, r)
	r.advance(30 * time.Second)
	r.clearLog()
	r.mu.Lock()
	r.fail = "pause"
	r.mu.Unlock()
	r.core.Second()
	r.mu.Lock()
	r.fail = ""
	r.mu.Unlock()
	if got := r.steps(); !subsequence(got, []string{"resume", "pause", "resume", "balloon 0"}) {
		t.Fatalf("a tick whose pause failed did %v, want a resume after the pause", got)
	}
	if r.core.paused(rec.ID) || r.record(rec.ID).Paused {
		t.Error("the VM reads paused after its tick's pause failed")
	}
}

// TestADegradedVMNeverIdlePauses keeps a degraded VM running, so the sweep's pings can heal it
func TestADegradedVMNeverIdlePauses(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	r.setSilent(true)
	r.advance(31 * time.Second)
	r.core.Sweep()
	if got := r.record(rec.ID); got.State != records.StateDegraded {
		t.Fatalf("31 s of silence reads %s", got.State)
	}
	r.advance(40 * time.Second)
	r.core.Sweep()
	if r.core.paused(rec.ID) {
		t.Fatal("a degraded VM paused as idle, where no ping reaches it")
	}
	r.setSilent(false)
	r.advance(10 * time.Second)
	r.core.Sweep()
	if got := r.record(rec.ID); got.State != records.StateRunning {
		t.Errorf("an agent that answers again leaves the VM %s", got.State)
	}
}

// TestARolledBackChangeIsWrittenAgain writes the record back once a racing write took the change
func TestARolledBackChangeIsWrittenAgain(t *testing.T) {
	for _, call := range []string{"SetLifetime", "OpenGate"} {
		t.Run(call, func(t *testing.T) {
			r := newRig(t)
			rec := r.create(r.prod(), "k1", "2x2", time.Hour)
			old := r.record(rec.ID)
			mend := breakStore(t, r, rec.ID)
			var once sync.Once
			r.core.saved = func(id string, err error) {
				if err == nil {
					return
				}
				once.Do(func() {
					// another writer takes the record between the refusal and the rollback
					mend()
					_ = r.core.save(r.core.live(id))
				})
			}
			var err error
			switch call {
			case "SetLifetime":
				err = r.core.SetLifetime(r.prod(), rec.ID, r.clock().Add(3*time.Hour))
			default:
				_, err = r.core.OpenGate(context.Background(), r.prod(), rec.ID, 8080)
			}
			r.core.saved = nil
			if err == nil {
				t.Fatalf("%s answered nil with its write refused", call)
			}
			r.advance(10 * time.Second)
			r.core.Sweep()
			got := r.record(rec.ID)
			if !got.ExpiresAt.Equal(old.ExpiresAt) || got.RouteTokenHash != old.RouteTokenHash ||
				got.GatePort != old.GatePort {
				t.Errorf("the disk holds expiry %s, token %q, port %d the caller was told failed",
					got.ExpiresAt, got.RouteTokenHash, got.GatePort)
			}
		})
	}
}

// TestIdleSkipsAVMWhoseRecordIsOwed fills no balloon for a pause whose write would be refused too
func TestIdleSkipsAVMWhoseRecordIsOwed(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.core.Sweep()
	r.advance(61 * time.Second)
	mend := breakStore(t, r, rec.ID)
	r.core.Sweep()
	if r.core.paused(rec.ID) {
		t.Fatal("a VM paused with its pause write refused")
	}
	r.advance(10 * time.Second)
	r.clearLog()
	r.core.Sweep()
	if got := r.steps(); slices.Contains(got, "balloon 1536") {
		t.Errorf("a VM whose record is owed filled its balloon again: %v", got)
	}
	mend()
	for range 2 {
		r.advance(10 * time.Second)
		r.core.Sweep()
	}
	if !r.core.paused(rec.ID) || !r.record(rec.ID).Paused {
		t.Error("the VM did not pause once its record was written")
	}
}

// TestPruneKeepsATombWhoseSlotStands keeps the record that names a slot still held for its VM
func TestPruneKeepsATombWhoseSlotStands(t *testing.T) {
	r := newRig(t)
	rec := r.create(r.prod(), "k1", "2x2", time.Hour)
	r.slots.setStuck(true)
	if err := r.core.Destroy(context.Background(), r.prod(), rec.ID,
		records.EndDestroyed); err == nil {
		t.Fatal("an end whose netns stays answered nil")
	}
	r.advance(25 * time.Hour)
	r.core.Sweep()
	if _, ok, err := r.store.Get(rec.ID); err != nil || !ok {
		t.Fatalf("a tombstone whose slot stands was pruned: %v %v", ok, err)
	}
	r.slots.setStuck(false)
	r.core.Sweep()
	if r.core.slotsHeld() != 0 {
		t.Errorf("%d slots held once the teardown went through", r.core.slotsHeld())
	}
}
