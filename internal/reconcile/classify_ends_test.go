package reconcile

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

// selfEnds are the 15 end reasons the daemon's records package names, each with a row in self
var selfEnds = []string{
	"destroyed", "lifetime", "guest_exit", "vmm_crash", "oom", "host_oom", "memory_reclaim",
	"host_reboot", "daemon_lost", "create_failed", "disk_failed", "abuse_scan", "abuse_flood",
	"abuse_mining", "abuse_spoof",
}

// daemonEnds are the string constants named End* in the daemon's records package
func daemonEnds(t *testing.T) []string {
	t.Helper()
	path := filepath.Join("..", "..", "host", "internal", "records", "records.go")
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, s := range g.Specs {
			v := s.(*ast.ValueSpec)
			for i, name := range v.Names {
				if !strings.HasPrefix(name.Name, "End") {
					continue
				}
				// An End constant whose value is not a plain string would hide a reason
				if i >= len(v.Values) {
					t.Fatalf("%s has no value of its own", name.Name)
				}
				lit, ok := v.Values[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					t.Fatalf("%s is not a string literal", name.Name)
				}
				reason, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatal(err)
				}
				out = append(out, reason)
			}
		}
	}
	return out
}

func TestSelfEndsAreTheDaemons(t *testing.T) {
	daemon := daemonEnds(t)
	slices.Sort(daemon)
	known := slices.Sorted(slices.Values(selfEnds))
	if len(known) != 15 || !slices.Equal(daemon, known) {
		t.Fatalf("the daemon writes %v, the self classifier knows %v", daemon, known)
	}
	// Under these rules no known reason classes as a reason the router does not know
	r := config.DefaultAbuse()
	r.SelfCrashOutage, r.SelfAbuse = true, "abuse"
	late := Live{State: store.PlacementTerminating, Deadline: now.Add(-time.Minute)}
	unknown := Classify("self", status("gone", "", "cosmic_ray"), late, now, r)
	for _, k := range selfEnds {
		if got := Classify("self", status("gone", "", k), late, now, r); got == unknown {
			t.Errorf("%s classes as a reason the router does not know, %+v", k, got)
		}
	}
}

func TestReadmeNamesEverySelfEnd(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, bullet, ok := strings.Cut(string(b), "\n- `self` reads the daemon's end reason.")
	if !ok {
		t.Fatal("README.md has no bullet for self's end reasons")
	}
	bullet, _, _ = strings.Cut(bullet, "\n- ")
	bullet = strings.Join(strings.Fields(bullet), " ")
	for _, k := range selfEnds {
		if !strings.Contains(bullet, "`"+k+"`") {
			t.Errorf("the self bullet does not name %s", k)
		}
	}
	// R8 turns power-off and halt into the reboot reset, so each ends as guest_exit
	const causes = "`guest_exit` (a guest reboot, panic, power-off, halt or sysrq `o`,"
	if !strings.Contains(bullet, causes) {
		t.Errorf("the self bullet does not name the causes of guest_exit as %s", causes)
	}
}
