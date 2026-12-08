package saga

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/bugnet-sh/bugnet-router/internal/config"
	"github.com/bugnet-sh/bugnet-router/internal/image"
	"github.com/bugnet-sh/bugnet-router/internal/placement"
	"github.com/bugnet-sh/bugnet-router/internal/provider"
	"github.com/bugnet-sh/bugnet-router/internal/store"
)

// runnerPath is where the router uploads bugnet-run when the sandbox's image has none to use
const runnerPath = image.UploadedRunnerPath

// RunnerPath is runnerPath for a probe that runs the runner's ping
const RunnerPath = runnerPath

// errImageMismatch means the sandbox's manifest is not the base image the settings name
var errImageMismatch = errors.New("saga: sandbox image is not the accepted base image")

// reasonImageMismatch is the attempt and failure reason of errImageMismatch
const reasonImageMismatch = "image_mismatch"

// Boot step timeouts, kept in config so its gpu_placing_budget check reads the same values
const (
	readyTimeout  = config.DefaultReadyTimeout
	uploadTimeout = config.UploadTimeout
)

// errNoRunnerBuild means the router has no bugnet-run build for the sandbox's architecture
var errNoRunnerBuild = errors.New("no bugnet-run build")

// BootPlan says what one sandbox is booted for
type BootPlan struct {
	Placement            uuid.UUID
	KeyID                string
	NeedPreview, NeedSSH bool
	Restricted           []string // the package's egress.allow
	// Pool runs setup's pool phase and harden, then stops before every step that needs an id
	Pool bool
}

// BootReport is what a boot did, which start samples record
type BootReport struct {
	GateReady bool
	// ReadyMS is the wait for the provider to answer, RunnerMS the runner upload and ping and
	// GateMS the gate steps, each store.NoStep until its step ran
	ReadyMS, RunnerMS, GateMS int
	// GateReadyAt is when the gate first answered, zero when it never did
	GateReadyAt time.Time
	// CAVersion is the Bugnet CA version the sandbox trusts, 0 for none
	CAVersion int
	// SSH is the sshd ssh-up made ready, nil when the order needs no SSH
	SSH *store.SSHHost
	// Image is the manifest the sandbox's image carries, nil when it has no base image
	Image *image.Manifest
	// RunnerBaked says the image's runner matched the router's build, so nothing was uploaded
	RunnerBaked bool
	// Reseed is setup's answer for its seed, ioctl, write or failed, empty when it gave none
	Reseed string
}

// Prepared is what Prepare learned that the ready writes store
type Prepared struct {
	// Ref carries the gate route's Meta entries, kept only in provider_ref
	Ref   provider.Ref
	KeyID string
	// GateReadyAt is zero when the gate never answered
	GateReadyAt time.Time
	SSHHost     *store.SSHHost
	// CAVersion is secrets.ca_version when setup installed, checked or appended it, else 0
	CAVersion int
	// GateMS is the time the gate steps took, store.NoStep when they did not run
	GateMS int
	// Image is the member row's record or the path's own Boot's, nil for none
	Image *image.Manifest
	// Reseed is setup's answer for its seed when Prepare ran it, empty otherwise
	Reseed string
}

// errRestricted means a restricted package reached a provider without egress control
var errRestricted = errors.New("a restricted package needs a provider with egress control")

// Boot waits for a created sandbox, puts the runner in place, runs setup and harden, then Prepare
//
// With Pool set it stops after harden, as setup's pool phase left it, and Prepare runs once the
// sandbox has a placement. Every path that calls Prepare itself runs Boot with Pool set first, or
// none at all for a parked member, so no sandbox runs Prepare twice.
func (s *Saga) Boot(ctx context.Context, prov provider.Provider, ref provider.Ref,
	b BootPlan) (provider.Ref, BootReport, error) {
	ctx, span := s.span(ctx, "saga.boot")
	ref, rep, err := s.bootSteps(ctx, prov, ref, b)
	finish(span, err)
	return ref, rep, err
}

func (s *Saga) bootSteps(ctx context.Context, prov provider.Provider, ref provider.Ref,
	b BootPlan) (provider.Ref, BootReport, error) {
	rep := BootReport{ReadyMS: store.NoStep, RunnerMS: store.NoStep, GateMS: store.NoStep}
	if len(b.Restricted) > 0 && !prov.Capabilities().EgressControl {
		return ref, rep, errRestricted
	}
	ref, err := s.boot(ctx, prov, ref, &rep)
	if err != nil {
		return ref, rep, err
	}
	var ans runnerAnswer
	var key string
	if b.Pool {
		ans, err = s.setupPool(ctx, prov, ref, rep.Image)
	} else {
		if key, err = s.gateKey(prov, b.KeyID, b.Placement); err != nil {
			return ref, rep, fmt.Errorf("gate key: %w", err)
		}
		ans, err = s.setup(ctx, prov, ref, key, false, rep.Image)
	}
	if err != nil {
		return ref, rep, fmt.Errorf("setup: %w", err)
	}
	if slices.Contains(caTrusted, ans.CA) {
		rep.CAVersion = s.d.Boot.CAVersion
	}
	rep.Reseed = ans.Reseed
	s.d.Log.Info("sandbox set up", "placement", b.Placement, "provider", prov.Name(),
		"ca", ans.CA, "init", ans.Init, "reseed", ans.Reseed, "pool", b.Pool)
	if required, err := s.harden(ctx, prov, ref); err != nil {
		if required {
			return ref, rep, fmt.Errorf("harden: %w", err)
		}
		s.d.Log.Warn("harden failed where it is not required", "placement", b.Placement,
			"provider", prov.Name(), "err", err)
	}
	if b.Pool {
		return ref, rep, nil
	}
	prep, err := s.prepare(ctx, prov, ref, b.KeyID, b.Placement, placement.Requirements{
		Preview: b.NeedPreview, SSH: b.NeedSSH,
	}, false, rep.CAVersion, rep.Image)
	rep.GateMS = prep.GateMS
	rep.GateReady, rep.GateReadyAt = !prep.GateReadyAt.IsZero(), prep.GateReadyAt
	rep.SSH = prep.SSHHost
	return prep.Ref, rep, err
}

// Prepare runs the start steps that need the placement id, a cold start's setup first when pooled
//
// Pooled, setup runs again in its full or nogate phase with a fresh seed, the gate key where the
// sandbox has a gate and the CA fields of a cold start. Otherwise Boot ran that setup already and
// Prepare starts at the gate's route, which a sandbox without a gate skips. Either way its CA
// answer fills Prepared.CAVersion.
func (s *Saga) Prepare(
	ctx context.Context, prov provider.Provider, ref provider.Ref, id uuid.UUID,
	req placement.Requirements, pooled bool,
) (Prepared, error) {
	ctx, span := s.span(ctx, "saga.prepare")
	prep, err := s.prepare(ctx, prov, ref, s.keyID, id, req, pooled, 0, nil)
	finish(span, err)
	return prep, err
}

// prepare is Prepare with the key id the placement was created under and, for a sandbox that
// Boot set up, the CA version that setup reported
func (s *Saga) prepare(
	ctx context.Context, prov provider.Provider, ref provider.Ref, keyID string, id uuid.UUID,
	req placement.Requirements, pooled bool, caVersion int, img *image.Manifest,
) (Prepared, error) {
	prep := Prepared{
		Ref: ref, KeyID: keyID, CAVersion: caVersion, GateMS: store.NoStep, Image: img,
	}
	key, err := s.gateKey(prov, keyID, id)
	if err != nil {
		return prep, fmt.Errorf("gate key: %w", err)
	}
	if pooled {
		ans, err := s.setup(ctx, prov, ref, key, false, img)
		if err != nil {
			return prep, fmt.Errorf("setup: %w", err)
		}
		if slices.Contains(caTrusted, ans.CA) {
			prep.CAVersion = s.d.Boot.CAVersion
		}
		prep.Reseed = ans.Reseed
		s.d.Log.Info("pooled sandbox set up", "placement", id, "provider", prov.Name(),
			"ca", ans.CA, "init", ans.Init, "reseed", ans.Reseed)
	}
	if profiles[prov.Name()].noGate {
		// Without a gate the sandbox serves no previews, and SSH only through its own server
		if req.Preview || (req.SSH && !s.d.Registry.NativeSSH(prov)) {
			return prep, fmt.Errorf("gate: %w", errNoGate)
		}
	} else {
		gateStart := s.now()
		var at time.Time
		ref, at, err = s.openGate(ctx, prov, ref, key)
		prep.GateMS = int(s.now().Sub(gateStart).Milliseconds())
		prep.Ref = ref
		switch {
		case err == nil:
			prep.GateReadyAt = at
		case req.Preview || req.SSH:
			return prep, fmt.Errorf("gate: %w", err)
		default:
			s.d.Log.Warn("gate not ready, the order needs neither previews nor SSH",
				"placement", id, "provider", prov.Name(), "err", err)
		}
	}
	if req.SSH && !s.d.Registry.NativeSSH(prov) {
		host, err := s.sshUp(ctx, prov, ref, id, nil, pooled)
		if err != nil {
			return prep, fmt.Errorf("ssh-up: %w", err)
		}
		prep.SSHHost = &host
	}
	// The sampler starts last, so harden's and ssh-up's installs never count as the user's disk
	if _, err := s.setup(ctx, prov, ref, key, true, img); err != nil {
		s.d.Log.Warn("setup with the sampler", "placement", id,
			"provider", prov.Name(), "err", err)
	}
	return prep, nil
}

// gateKey derives a placement's gate key, none for a provider whose sandboxes have no gate
func (s *Saga) gateKey(prov provider.Provider, keyID string, id uuid.UUID) (string, error) {
	if profiles[prov.Name()].noGate {
		return "", nil
	}
	return s.d.Keys.GateKey(keyID, id)
}

// boot waits for a created sandbox, reads its image manifest and puts the runner in place
//
// The manifest is read before any write. A baked runner that matches the router's build is pinged
// where it is and nothing is uploaded, otherwise the router's build goes to the upload path.
func (s *Saga) boot(
	ctx context.Context, prov provider.Provider, ref provider.Ref, rep *BootReport,
) (provider.Ref, error) {
	readyCtx, cancel := context.WithTimeout(ctx, s.readyTimeoutFor(prov))
	defer cancel()
	start := s.now()
	ref, err := WaitReady(readyCtx, prov, ref)
	rep.ReadyMS = int(s.now().Sub(start).Milliseconds())
	if err != nil {
		return ref, fmt.Errorf("wait ready: %w", err)
	}
	if !prov.Capabilities().NeedsRunnerUpload {
		return ref, nil
	}
	ictx, ispan := s.span(ctx, "saga.image_read")
	err = s.readImage(ictx, prov, ref, rep)
	finish(ispan, err)
	if err != nil {
		return ref, err
	}
	start = s.now()
	uctx, uspan := s.span(ctx, "saga.runner_upload")
	defer func() { finish(uspan, err) }()
	if rep.Image != nil && s.bakedRunner(uctx, prov, ref, *rep.Image) {
		rep.RunnerBaked = true
		return withMeta(ref, map[string]string{"runner": image.RunnerPath}), nil
	}
	err = s.uploadRunner(uctx, prov, ref)
	rep.RunnerMS = int(s.now().Sub(start).Milliseconds())
	return ref, err
}

// readyTimeoutFor is how long a new sandbox of prov may take to become ready
func (s *Saga) readyTimeoutFor(prov provider.Provider) time.Duration {
	if d, ok := s.d.ReadyTimeouts[prov.Name()]; ok {
		return d
	}
	return readyTimeout
}

// WaitReady waits for the sandbox and adds the Meta entries a ReadyReporter learned meanwhile
func WaitReady(
	ctx context.Context, prov provider.Provider, ref provider.Ref,
) (provider.Ref, error) {
	r, ok := provider.As[provider.ReadyReporter](prov)
	if !ok {
		return ref, prov.WaitReady(ctx, ref)
	}
	meta, err := r.ReadyMeta(ctx, ref)
	if err != nil {
		return ref, err
	}
	return withMeta(ref, meta), nil
}

// readImage reads the sandbox's manifest and refuses one the settings do not accept
func (s *Saga) readImage(
	ctx context.Context, prov provider.Provider, ref provider.Ref, rep *BootReport,
) error {
	m, ok, err := image.Read(ctx, prov, ref)
	switch {
	case errors.Is(err, image.ErrManifest):
		return s.mismatch(prov, "the manifest is malformed")
	case err != nil:
		return fmt.Errorf("read the image manifest: %w", err)
	case !ok:
		if len(s.d.ImageAccept) > 0 && !s.d.Registry.ImageExempt(prov) {
			return s.mismatch(prov, "the sandbox has no manifest")
		}
		return nil
	}
	switch {
	case m.Version != s.d.Registry.ImageVersion(prov):
		return s.mismatch(prov, "the manifest's version is not the provider's")
	case len(s.d.ImageAccept) > 0 && !s.d.Registry.ImageExempt(prov) &&
		!slices.Contains(s.d.ImageAccept, m.Version):
		return s.mismatch(prov, "the manifest's version is not accepted")
	case s.d.ImageChannel != "" && m.Channel != s.d.ImageChannel:
		return s.mismatch(prov, "the manifest's channel is not the router's")
	}
	rep.Image = &m
	return nil
}

func (s *Saga) mismatch(prov provider.Provider, why string) error {
	s.d.Log.Error("sandbox image mismatch", "provider", prov.Name(), "why", why)
	return fmt.Errorf("%w: %s", errImageMismatch, why)
}

// bakedRunner reports whether the image's runner is the router's build and answers a ping
func (s *Saga) bakedRunner(
	ctx context.Context, prov provider.Provider, ref provider.Ref, m image.Manifest,
) bool {
	arch := "amd64"
	if ref.Meta["arch"] == "arm64" {
		arch = "arm64"
	}
	data := s.d.Runners[arch]
	sum := sha256.Sum256(data)
	if len(data) == 0 || m.RunnerSHA256[arch] != hex.EncodeToString(sum[:]) {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, uploadTimeout)
	defer cancel()
	if err := pingRunner(ctx, prov, ref, image.RunnerPath); err != nil {
		s.d.Log.Warn("baked runner did not answer, uploading", "provider", prov.Name(),
			"err", err)
		return false
	}
	return true
}

// uploadRunner writes the build for the sandbox's architecture and checks that it runs there
func (s *Saga) uploadRunner(ctx context.Context, prov provider.Provider, ref provider.Ref) error {
	arch := "amd64"
	if ref.Meta["arch"] == "arm64" {
		arch = "arm64"
	}
	data := s.d.Runners[arch]
	if len(data) == 0 {
		return fmt.Errorf("%w for %s", errNoRunnerBuild, arch)
	}
	ctx, cancel := context.WithTimeout(ctx, uploadTimeout)
	defer cancel()
	if err := prov.WriteFile(ctx, ref, runnerPath, data, 0o755); err != nil {
		return fmt.Errorf("upload runner: %w", err)
	}
	return pingRunner(ctx, prov, ref, runnerPath)
}

// pingRunner runs the runner at path with ping and waits for it to exit 0
func pingRunner(
	ctx context.Context, prov provider.Provider, ref provider.Ref, path string,
) error {
	stream, err := prov.Exec(ctx, ref, provider.ExecSpec{Argv: []string{path, "ping"}})
	if err != nil {
		return fmt.Errorf("runner ping: %w", err)
	}
	defer func() { _ = stream.Close() }()
	if _, err := io.Copy(io.Discard, stream); err != nil {
		return fmt.Errorf("runner ping output: %w", err)
	}
	code, err := stream.Wait()
	if err != nil {
		return fmt.Errorf("runner ping: %w", err)
	}
	if code != 0 {
		return fmt.Errorf("runner ping exited %d", code)
	}
	return nil
}
