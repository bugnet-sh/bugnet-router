package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bugnet-sh/bugnet-router/host/internal/abuse"
	"github.com/bugnet-sh/bugnet-router/host/internal/admit"
	"github.com/bugnet-sh/bugnet-router/host/internal/cgroup"
	"github.com/bugnet-sh/bugnet-router/host/internal/core"
	"github.com/bugnet-sh/bugnet-router/host/internal/ctl"
	"github.com/bugnet-sh/bugnet-router/host/internal/disk"
	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
	"github.com/bugnet-sh/bugnet-router/host/internal/images"
	"github.com/bugnet-sh/bugnet-router/host/internal/logdrain"
	"github.com/bugnet-sh/bugnet-router/host/internal/netslot"
	"github.com/bugnet-sh/bugnet-router/host/internal/records"
	"github.com/bugnet-sh/bugnet-router/host/internal/recovery"
	"github.com/bugnet-sh/bugnet-router/host/internal/routes"
	"github.com/bugnet-sh/bugnet-router/host/internal/templates"
	"github.com/bugnet-sh/bugnet-router/host/internal/window"
)

// coreKind is the self host core, bugnet-host.service as root (spec 3.1)
const coreKind = "core"

// shutdownWait is how long open calls get to end once the core stops
var shutdownWait = 10 * time.Second

// HelpersCgroup is the processless parent of each helper's and pull's group, outside the unit (R32)
const HelpersCgroup = cgroup.Root + "/bugnet-host-helpers"

// logsUser is the user the log drain runs as, the log socket's only peer
const logsUser = "bnlogs"

func init() {
	kinds[coreKind] = func(args []string) int {
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
		defer stop()
		return coreMain(ctx, args, os.Stderr)
	}
}

// paths are where a core keeps its state and sockets, a production core's by default
type paths struct {
	config, state, sock, keys, helpers, cacheUnit, exe, window string
	// reboot lets the patch window reboot the host, which a scratch core in a test never does
	reboot bool
}

// coreMain reads host.toml and runs the core until ctx ends
func coreMain(ctx context.Context, args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet(coreKind, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var p paths
	fs.StringVar(&p.config, "config", "/etc/bugnet-host/host.toml", "the host's settings")
	fs.StringVar(&p.state, "state", disk.DefaultStateDir, "records, pool, images and logs")
	fs.StringVar(&p.sock, "sock", filepath.Dir(ctl.Socket), "the folder of the core's sockets")
	fs.StringVar(&p.keys, "keys", core.KeysDir, "the API's server pair and client CA")
	fs.StringVar(&p.helpers, "helpers", HelpersCgroup, "the helpers' parent group")
	fs.StringVar(&p.cacheUnit, "cache-unit", cgroup.CacheUnit, "the cache group's scope unit")
	fs.StringVar(&p.exe, "exe", "", "bugnet-host itself, the shipped one beside firecracker")
	fs.StringVar(&p.window, "window", window.SavedFile, "the window's announced time, on tmpfs")
	fs.BoolVar(&p.reboot, "reboot", true, "the patch window may reboot the host")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return 2
	}
	logger := log.New(stderr, "bugnet-host core: ", 0)
	cfg, err := hostcfg.Load(p.config)
	if err != nil {
		logger.Print(err)
		return 1
	}
	if err := runCore(ctx, cfg, p, logger); err != nil {
		logger.Print(err)
		return 1
	}
	return 0
}

// runCore wires the core's parts, recovers the host, then serves until ctx ends (S21)
func runCore(ctx context.Context, cfg hostcfg.Config, p paths, logger *log.Logger) error {
	if os.Geteuid() != 0 {
		return errors.New("the core runs as root")
	}
	// one core per state folder, so a second never runs recovery under a live one
	lock, err := lockState(p.state)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	// current is resolved once, so a ship that moves it never mixes two releases in one core
	bin, err := filepath.EvalSymlinks(cfg.Firecracker.Dir)
	if err != nil {
		return err
	}
	cfg.Firecracker.Dir = bin
	if p.exe == "" {
		p.exe = filepath.Join(bin, "bugnet-host")
	}
	fcVersion, err := window.BinaryVersion(ctx, filepath.Join(bin, "firecracker"))
	if err != nil {
		// the core cordons on an unread version, so the line says why
		logger.Printf("firecracker --version: %v", err)
	}
	store, err := records.Open(p.state)
	if err != nil {
		return err
	}
	imagesDir := filepath.Join(p.state, "images")
	if err := os.MkdirAll(imagesDir, 0o711); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.Firecracker.TemplatesDir, 0o755); err != nil {
		return err
	}
	// the release check's unit binds this folder in, all of the state folder it may write
	if err := os.MkdirAll(filepath.Join(p.state, window.ReleaseFolder), 0o755); err != nil {
		return err
	}
	cache := cgroup.CacheScope(cfg.Admission)
	cache.Unit = p.cacheUnit
	cacheGroup, err := cache.Hold()
	if err != nil {
		return fmt.Errorf("the cache group: %w", err)
	}
	pool, err := disk.Open(p.state)
	if err != nil {
		return fmt.Errorf("the thin pool: %w", err)
	}
	pool.PreRead = disk.CachePreRead(cacheGroup, p.exe)
	if err := os.MkdirAll(p.helpers, 0o755); err != nil {
		return fmt.Errorf("the helpers' group: %w", err)
	}
	// the store takes only templates of the Firecracker the core runs (spec 4.3)
	tpls := templates.NewStore(cfg.Firecracker.TemplatesDir, window.CleanVersion(fcVersion),
		pool.PreRead)
	agents := core.NewAgents(cfg, p.exe, p.helpers)
	policy, err := netslot.NewPolicy(cfg.Network)
	if err != nil {
		return err
	}
	tableHash, tableErr := shippedHash(cfg)
	kmsg := disk.NewKmsgWatcher(nil)
	if names, err := pool.DiskNames(); err == nil {
		kmsg = disk.NewKmsgWatcher(names)
	} else {
		logger.Printf("the pool's disks: %v", err)
	}
	files := window.HostFiles()
	files.Dir = p.state
	facts := hostFacts{Files: files, smartLog: filepath.Join(p.state, "smart.log"),
		tableHash: tableHash, tableErr: tableErr, kmsg: kmsg,
		bootIDs: "/proc/sys/kernel/random/boot_id",
		certs: map[string]string{"api": core.ServerTLSFiles(p.keys).Cert,
			"relay": filepath.Join(cfg.Relay.CertDir, hostcfg.GateCertFile)}}
	heartbeat := records.NewHeartbeat(filepath.Join(p.state, "heartbeat"))
	c := core.NewCore(core.CoreDeps{
		Cfg: cfg, Records: store, Gate: admit.NewGate(cfg.Admission), Disks: pool,
		Memory: core.SystemMemory{}, Cgroups: core.SystemCgroups{}, Templates: tpls,
		Host: hostReader{}, Jails: core.SystemJails{}, Waiters: core.SystemWaiters{Exe: p.exe},
		VMMs: core.SystemVMMs{}, Slots: core.SystemSlots{}, Agents: agents,
		Detector: abuse.New(cfg.Detector), Heartbeat: heartbeat, Facts: facts, Policy: policy,
		LogsDir: filepath.Join(p.state, "logs"), HelpersCgroup: p.helpers,
		Version: filepath.Base(bin), FCVersion: fcVersion, Reboot: reboot(p.reboot),
		WindowStore: window.SavedAt{Path: p.window},
		// the state disk keeps the cordons only an uncordon clears through a reboot (R69)
		Cordons: window.CordonsAt{Path: filepath.Join(p.state, window.CordonsName)},
	})
	defer c.Close()
	if err := images.ClearStages(imagesDir); err != nil {
		c.Note("image stages", err)
	}
	// recovery ends or adopts every record before the pool fills or admission opens (R38)
	rep, err := recovery.Run(ctx, recovery.Deps{
		Cfg: cfg, Records: store, Heartbeat: heartbeat, Pool: pool,
		Cgroups: recovery.SystemCgroups{}, Waiters: core.SystemWaiters{Exe: p.exe},
		Templates: tpls, Agents: agents, Slots: core.SystemSlots{}, Jails: core.SystemJails{},
		Parts: recovery.NewParts(cfg, p.helpers), Core: c, HostHash: netslot.HostHash,
		HostTableHash: tableHash, Mount: recovery.ReadMount, ClockSynced: recovery.ClockSynced,
	})
	if err != nil {
		// the core stays cordoned, its adopted VMs still swept (Task 20)
		c.Note("recovery", err)
	}
	logger.Printf("recovered: %d adopted, %d degraded, %d ended, %d orphans, cordoned %v %s",
		rep.Adopted, rep.Degraded, len(rep.Ended), rep.Orphans, rep.Cordoned, rep.Reason)
	a := &app{cfg: cfg, core: c, records: store, images: imagesDir, keys: p.keys, exe: p.exe,
		helpers: p.helpers, pool: pool, pull: pullAs, now: time.Now,
		tdeps: templates.Deps{Cfg: cfg, Store: tpls, Images: imagesDir,
			Kernel: filepath.Join(bin, "vmlinux"), Disks: pool, Builders: c,
			FCVersion: window.CleanVersion(fcVersion)}}
	return serveCore(ctx, cfg, p, c, a, kmsg, logger)
}

// serveCore serves the sockets, the API and the sweeps until ctx ends or the control socket fails
func serveCore(ctx context.Context, cfg hostcfg.Config, p paths, c *core.Core, a *app,
	kmsg *disk.KmsgWatcher, logger *log.Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	a.life = ctx
	// the first sweep reads the host before any command, so no status or ping reads ok unread
	c.Sweep()
	var wg sync.WaitGroup
	ctlErr := make(chan error, 1)
	wg.Go(func() {
		err := ctl.Serve(ctx, filepath.Join(p.sock, filepath.Base(ctl.Socket)),
			dispatch(a.handlers()))
		ctlErr <- err
		cancel()
	})
	wg.Go(func() {
		err := routes.Serve(ctx, filepath.Join(p.sock, filepath.Base(routes.Socket)), c.Route,
			func(id string) error { return c.RelayWake(ctx, id) })
		c.Note("route socket", err)
	})
	wg.Go(func() {
		uid, err := userID(logsUser)
		if err == nil {
			err = c.ServeLogs(ctx, filepath.Join(p.sock, filepath.Base(logdrain.Socket)), uid)
		}
		c.Note("log socket", err)
	})
	wg.Go(func() {
		srv := core.NewServer(apiDeps(cfg, a.records, c))
		err := serveAPI(ctx, cfg, srv.Handler(), core.ServerTLSFiles(p.keys))
		if err != nil && ctx.Err() == nil {
			logger.Printf("the API: %v", err)
			c.Note("api", err)
		}
	})
	wg.Go(func() {
		if err := kmsg.Run(ctx); err != nil && ctx.Err() == nil {
			c.Note("kernel log", err)
		}
	})
	// the 10 s sweep, the second's round and reclaim, the first sweep reading use and templates
	_ = c.Run(ctx)
	cancel()
	wg.Wait()
	select {
	case err := <-ctlErr:
		if err != nil {
			return fmt.Errorf("the control socket: %w", err)
		}
	default:
	}
	return nil
}

// apiDeps are the API's parts, the core its VMs and the dev_sources it allowed (R40)
func apiDeps(cfg hostcfg.Config, store *records.Store, c *core.Core) core.Deps {
	return core.Deps{Cfg: cfg, Records: store, VMs: c, DevSources: c}
}

// shippedHash is the hash bugnet_host must read, the shipped rules loaded in a scratch netns
func shippedHash(cfg hostcfg.Config) (string, error) {
	var vps netip.Addr
	for _, id := range cfg.Identities {
		if id.Name == core.SelfClient {
			a, err := netip.ParseAddr(id.From)
			if err != nil {
				return "", err
			}
			vps = a
		}
	}
	if !vps.IsValid() {
		return "", errors.New("host.toml names no self-client address")
	}
	return netslot.HostRulesHash(netslot.HostRules(cfg.Admission.MaxVMs, vps))
}

// reboot is core.SystemReboot, nil for a core that may never reboot the host
func reboot(may bool) func() error {
	if !may {
		return nil
	}
	return core.SystemReboot
}

// lockFile holds the state folder's one core, an exclusive flock for the core's life
const lockFile = "core.lock"

// lockState takes the state folder's lock, refusing while another core holds it
func lockState(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, lockFile), os.O_RDWR|os.O_CREATE|unix.O_NOFOLLOW,
		0o600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another core runs on %s: %w", dir, err)
	}
	return f, nil
}

// userID looks a service user's uid up
func userID(name string) (int, error) {
	u, err := user.Lookup(name)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(u.Uid)
}

// bindAPI binds the API, core.Listen unless a test sets it
var bindAPI = core.Listen

// serveAPI owns the API's ServeTLS until ctx ends, refusing an empty pin and returning why (R40)
func serveAPI(ctx context.Context, cfg hostcfg.Config, h http.Handler, f core.TLSFiles) error {
	srv, ln, err := bindAPI(cfg, h, f)
	if err != nil {
		return err
	}
	served := make(chan error, 1)
	go func() { served <- srv.ServeTLS(ln, "", "") }()
	select {
	case err := <-served:
		return fmt.Errorf("the API stopped serving: %w", err)
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), shutdownWait)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		// the calls still open past the wait are cut, and both errors say so
		err = errors.Join(err, srv.Close())
		<-served
		return err
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
