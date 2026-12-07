# deploy/host: the self host

The scripts, settings and units of Bugnet's own sandbox server, 62.210.129.131, which runs the
`bugnet-host` daemon (spec 3.12 and 8). Every setting goes through git and a ship; nothing is
edited by hand on the server.

- `setup-host.sh` sets the host up: kernel, swap, clock, firewall, sysctls, users, folders,
  units, udev. `--pool` makes the thin pool once (below). It is safe to run again.
- `check-host.sh` reads back every item `setup-host.sh` and a ship make, one `ok`, `skip` or
  `fail` line each.
- `ship-host.sh` ships the daemon, rolls it back, or makes the first ship (below).
- `host.toml` holds the daemon's settings, installed as `/etc/bugnet-host/host.toml`.
- `pins.conf` holds the SHA-256 pins of Firecracker, the jailer and the guest kernel, read by
  `ship-host.sh` and `host/scripts/host-test.sh`.
- `systemd/` holds the core, relay, log drain, patch window, heartbeat and release check units,
  and the jail tmpfs.
- `bugnet_host.nft`, `sysctl.conf` and `56-bugnet-thin.rules` are the host table, the kernel
  settings and the udev rule `setup-host.sh` installs.
- `host_test.go` and `units_test.go` are dry-run tests of the three scripts and the units:
  `GOWORK=off go test ./deploy/host/`.

## On the server

```text
/opt/bugnet/host/<version>/   bugnet-host, bugnet-hostctl, firecracker, jailer, vmlinux,
                              SHA256SUMS, COMMITS, deploy/host and deploy/vps/config
/opt/bugnet/host/current      the live release; previous names the one before it
/etc/bugnet-host/host.toml    settings, 0640 root:bugnet-host so the log drain reads it
/etc/bugnet-host/host.env     secrets only, 0600 root:root
/etc/bugnet-host/mining-pools.txt   the ranges each slot drops
/var/lib/bugnet-host/         records, images, templates, keys/ (0700),
                              relay/ (0750 root:bnrelay), fc-shipped, release/fc-release.json
/var/log/bugnet-ship-host.log every line of each ship's server half, 0600 root
```

Each release keeps its own `deploy/host` and `deploy/vps/config/mining-pools.txt`, so
`/opt/bugnet/host/current/deploy/host/check-host.sh` compares the host with the release it runs.

## A new or wiped server

1. Copy this folder and `deploy/vps/config/mining-pools.txt` to the server, keeping their places
   (`deploy/host` and `deploy/vps/config` side by side), then run `sudo ./setup-host.sh`. A run
   that changes the host table arms a revert timer (ruling R4): log in again over SSH and stop
   it, as the script says. Reboot once if it asks for kernel 6.8, then `sudo ./check-host.sh`
   reads `ok` or `skip` for every item. `sudo ./setup-host.sh --dry-run --pool` shows what the
   pool step of the first ship will wipe (below).
2. On the Mac, issue the daemon's certificates with `bugnet-dev mtls init --host --out DIR`.
   Commit the `cert_sha256` it prints for `self-client` and `dev-client` into `host.toml`
   (a ship refuses an identity called over TCP with no pin, whose core would serve no TCP).
   `deploy.sh mtls-host DIR/vps` installs the router's pair on the VPS.
3. Copy the relay's pair that `bugnet-certs` keeps in `/var/lib/bugnet-certs/self-h1` on the VPS
   (`fullchain.pem`, `key.pem`) to a private folder on the Mac.
4. Write the `host.env` lines into a private file on the Mac, one `NAME=value` a line:
   `BUGNET_HOST_PING_URL` and `BUGNET_HOST_FAIL_URL` (the outside heartbeat, needed), and
   `BUGNET_IMAGE_TOKEN` (a read-only package token, only while the self base image is
   private). No other name is taken.
5. From `lanes/c1/router` on `deploy/prod`:

   ```sh
   deploy/host/ship-host.sh --dry-run --first --keys DIR/server --env FILE --relay RELAY
   deploy/host/ship-host.sh --first --keys DIR/server --env FILE --relay RELAY
   ```

   Then delete the Mac's copies of `host-server-key.pem` and the relay's `key.pem`, and build
   the image (`scripts/image.sh build self`, then `scripts/image.sh check self`).

`--first` refuses a host whose core unit is enabled or running. One that stopped short (the pool,
a unit) runs again, with a new version.

## A ship

```sh
deploy/host/ship-host.sh --dry-run      # what it would do, the server only read
deploy/host/ship-host.sh                # ship the router checkout's HEAD
deploy/host/ship-host.sh --rollback     # back to previous
```

Production ships run from `lanes/c1/router` on `deploy/prod`, like `ship.sh`. The script
refuses a router, proto or run checkout with uncommitted changes, or with untracked files that
would ship (Go files, `host/`, `deploy/host/`), and a router off `deploy/prod` unless
`--allow-branch` is given, which warns.

In order, a ship:

1. Checks on the server, before anything is built: `current`, the core unit, the API's keys,
   the relay's `gate.pem`, the two heartbeat lines of `host.env`, and that the version is new
   (never `current`, `previous` or a name ending in `.new`). It says so when the Firecracker
   version changes (below). It refuses while the patch window cordons the core or the core's
   `drain_by` (the window's time or one an operator set with `drain-by`) comes within 1292 s,
   about 22 minutes, the longest the server half runs from that read to its uncordon: a ship's
   own cordon hides the window from the router, and its uncordon would call the window off.
   Ship once the window's reboot is done. The weekly time of `host.toml`'s `[window]` counts
   too, since a ship can make a fix pending itself (a Firecracker it ships, a reboot it needs).
   A ship refuses while the core unit runs but its core answers no `status` within 30 s
   (recovering or hung): wait until it answers, roll back, or stop the unit, after which a
   ship starts it. While no core runs, the window time it saved this boot
   (`/run/bugnet-host/window.json`) counts instead, past or within that time. A `--rollback`,
   the way back from a core that does not answer, goes on near a window with a note.
2. Builds `bugnet-host` and `bugnet-hostctl` for linux/amd64 with `CGO_ENABLED=0` (their
   seccomp filters assume no cgo), takes Firecracker, the jailer and the guest kernel from the
   cache `host-test.sh` fills, each checked against `pins.conf`, and the committed
   `deploy/host` and mining list from `git archive`.
3. Copies them over the admin SSH to `/opt/bugnet/host/<version>/`, `bugnet-host` 0755 (its
   memory copier runs as nobody), and checks `SHA256SUMS` there.
4. Points `current` at the new release and `previous` at the old one, each by a rename.
5. Installs `host.toml`, the mining list, every service, socket and timer of `systemd/`, and
   any `--keys` or `--env` given, then reloads systemd. The jail mount stays `setup-host.sh`'s,
   which remounts it when it changes.
6. Reads the running core's problem lines and cordon, cordons it, and waits while a VM record
   reads `creating`, at most 60 s (the router's `ready_timeout`). Of the old cordon it keeps
   the parts a restart may forget: an operator's reason, a suspected escape and a failed disk
   (a new core finds a kernel I/O line only while the kernel's ring still holds it). A person
   uncordons a kept disk part once the disk is replaced. The parts the core sets itself
   (recovery and its holds, such as `chrony unsynced` or `templates not read back`, a full
   pool, host table, Firecracker, the window) it sets again on its own, and the ship waits for
   them to clear. An operator's reason that reads like one of those is not kept. One hold is
   the exception, a stray VMM's (`VMM <pid> of <id> runs outside its scope`, or `unread: ...`):
   recovery ends that VM's record, so a restarted core does not raise it again while the VMM
   still runs outside every scope, where no destroy ends it. The ship keeps it, and a person
   ends that VMM, then uncordons. Just before the restart it reads the old core once more and
   keeps a part raised during the wait, ahead of the kept reason, which is cut to 170 bytes.
7. Restarts the core, the relay and the log drain, and the relay's socket too when its unit
   changed. VMs keep running. A core that refuses the control socket's dial serves no API
   either, and one that answers neither `status` nor the cordon within 30 s hangs, so a
   rollback restarts either uncordoned, as does a ship that found the core unit stopped and
   then finds it running. Such a rollback reads no earlier cordon, and opens sales once the new
   core reads ok: read `journalctl -u bugnet-host` for an escape, a stray VMM or an
   operator's cordon, and cordon the new core for it. A core keeps only an operator's and an
   escape's cordon as it restarts (`/var/lib/bugnet-host/cordons.json`), so the new core is
   cordoned at once, with the kept reason if there is one, as soon as it answers (up to 10
   minutes while it adopts its VMs).
8. Writes `fc-shipped` after the restart, so the old core never reads a version it does not
   run, puts a `--relay` pair through `bugnet-hostctl certs put`, and enables the patch window,
   heartbeat and release check timers.
9. Waits up to 180 s for `bugnet-hostctl status` to read ok. Every cordon part but the ship's
   own and the kept reason holds it, so a core that cordons itself (an unread Firecracker, a
   changed host table) fails the ship. An unread certificate, release check or `fc-shipped`
   and an old Firecracker still running must be gone even when the old core had them, and
   every other problem line must be one the old core already had. If not, the core stays
   cordoned for the kept reason and `ship-host status not ok`, and the script stops with the
   lines. A later ship or `--rollback` keeps that kept reason. A window that comes due during
   the ship stops it at once, leaving the cordon for the window's reboot to clear. The core
   that comes up after that reboot runs the new release uncordoned with its status never read,
   so read `bugnet-hostctl status` then, and cordon it until that reads ok.
10. Uncordons and reads the core take creates. A kept reason's cordon stays instead, and the
    script reads that every part of it still stands: a core that restarted during the ship and
    lost it is cordoned for it again, and the ship stops.

Each `bugnet-hostctl` call of the ship ends after 30 s, since the client waits up to an hour on
a core that takes the dial and never answers. The server half holds
`/run/bugnet-ship-host.lock`, in a folder only root writes. A second ship or rollback started
while the first one's server half runs stops in its server checks, before its build and copy.
One started earlier, during the first one's build and copy, stops at its own server half
instead. The server half writes every line to
`/var/log/bugnet-ship-host.log`, so a dropped SSH session leaves the ship going to its end.
Read that log after a drop. A stopped run names its way back: a ship's is `--rollback`, while
a rollback's is a fixed release, since a second `--rollback` brings back the release it left.

`--first` has no core to cordon: after step 5 it runs the release's `setup-host.sh --pool`,
enables and starts the units and the timers, and starts `bugnet-host-fcwatch.service` once
(`bugnet-hostctl fc-watch` in its confined unit), so the release check's line never holds the
first status. Every problem line then holds it.

`--rollback` builds and copies nothing: it checks the previous release's sums, swaps
`current` and `previous`, installs that release's settings and units, and restarts the same
way. A unit only the newer release had stays installed.

`--dry-run` prints every step and changes nothing, on the Mac or the server. It still runs
the server's checks over SSH, as root, reading only.

## Firecracker upgrades (ruling R65)

The daemon serves only the templates built by the Firecracker it runs. A ship that changes
the Firecracker version in `pins.conf` (or a rollback across one) says so first: every template
of every image version goes not ready once the core restarts, while live VMs keep the
Firecracker they run. Build a new image version at once with `scripts/image.sh build self`,
then list it in `[images] accept`. Until then `status` shows the missing templates and no
create succeeds; the ship does not wait on those lines.

## The thin pool

`setup-host.sh --pool` runs once, from the first ship. It takes the disk `[io] device` names
in the `host.toml` beside it (`sdb`):

- It refuses a disk that holds swap, an LVM or RAID volume, or a mount with anything but
  `lost+found` in it, so the root disk and any mounted data are never wiped. A filesystem on
  the disk that is not mounted is wiped without a look: read `--dry-run --pool` first.
- It drops the disk from grub-pc's install devices, refusing a disk grub boots from alone.
- It unmounts the disk's empty mounts, drops their `/etc/fstab` lines, wipes the disk and lays
  out two GPT partitions: `bugnet-thin-meta` (1 GiB) and `bugnet-thin-data`, which ends 1 MiB
  before the disk does, so a boot's probe of the whole disk reads no guest byte at either end.
- `56-bugnet-thin.rules` keeps udev's probe, LVM, md and bcache off both partitions by their
  GPT names, and links them as `/dev/disk/by-id/bugnet-thin-meta` and `-data`.
  `bugnet-hostctl pool init` gets those paths, which survive a reboot.

A disk already laid out keeps its partitions and gets a new pool.

The layout leaves the pool disk with a protective MBR and no boot code, and grub stays on the
other disk alone. Before the first `--first` on a server, check in the provider's console that
the BIOS boots the disk holding `/boot` first: a BIOS that tries the pool disk first stops
there, and the weekly patch window reboots the host unattended.

## Other settings the ship carries

- `bugnet-host.service` adds a blackhole route for the slots' `10.12.0.0/16` before the core
  starts, so a dial to a torn-down slot's address never leaves `eno1` (ruling R47).
  `check-host.sh blackhole` reads it.
- `check-host.sh` reads the window, heartbeat and release check units and timers, the core's
  `images` folder (0711) and `/sys/fs/cgroup/bugnet-host-helpers` once a release is shipped,
  and the relay's folder (0750 root:bnrelay, ruling R37) from `setup-host.sh` on.
- A ship carries `host.toml`, the mining list and the units, not the rest of what
  `setup-host.sh` installs. After a ship that changes `bugnet_host.nft`, `sysctl.conf`,
  `56-bugnet-thin.rules` or the jail mount, the core cordons for its host table and the ship
  stops cordoned. Run `sudo /opt/bugnet/host/current/deploy/host/setup-host.sh`, then
  `sudo /opt/bugnet/host/current/bugnet-hostctl uncordon` once `status` reads ok.

## Environment

- `BUGNET_HOST_SSH`: the ssh arguments with the destination last, by default
  `-i ~/.ssh/bugnet_sandbox -o BatchMode=yes bugnet@62.210.129.131`.
- `BUGNET_HOST_TEST_CACHE`: the cache of pinned binaries, by default
  `~/.cache/bugnet-host-test`, shared with `host-test.sh`.
- `BUGNET_HOST_ROOT`: moves every server path under a test folder, with `--dry-run` only.

The tests run on macOS's bash 3.2 and in a Linux container with bash 5.
`TestShipHostLockFree` needs `flock`, which macOS lacks, so it runs in the container alone.
`TestShipHostCallBound` needs coreutils' `timeout`, which stock macOS lacks too.
