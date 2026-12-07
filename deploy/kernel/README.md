# The self provider's guest kernel

Every `self` microVM boots this kernel (spec 4.1). It is Firecracker's 6.1 microVM config, as
pinned in `pins.conf`, built on the kernel.org 6.1 long-term source with the patches in
`patches/`, plus the nftables options `bugnet-run harden` needs. A kernel change means new
templates.

| File | What it holds |
|---|---|
| `pins.conf` | Source URL and hash, config and patch hashes, base config, container, snapshot |
| `config-6.1-bugnet` | The full resolved config the build uses |
| `patches/` | Kernel patches, applied in name order |
| `build.sh` | `--check`, `--make-config` and the build |
| `builds/<tag>.json` | One record per `kernel-*` tag, committed |
| `kernel_test.go` | Tests of `--check`, the build's record, the pins, the records and the CI jobs |

## Commands

```sh
deploy/kernel/build.sh --check          # the options, the config's pin, the patches' pins
deploy/kernel/build.sh --make-config    # rewrites config-6.1-bugnet from Firecracker's config
deploy/kernel/build.sh                  # builds dist/out/vmlinux-6.1-bugnet
deploy/kernel/build.sh --tag kernel-6.1.193-2   # also writes builds/kernel-6.1.193-2.json
```

`--check` needs no Docker or network. It prints `ok` or `fail` per item and exits 1 on any
`fail`. It passes only when the config has `CONFIG_NF_TABLES`, `NF_TABLES_INET`, `NFT_CT`,
`NFT_REJECT`, `NFT_REJECT_INET`, `TUN`, `FUSE_FS`, `VMGENID`, `VIRTIO_BALLOON`, `IP_PNP`,
`VIRTIO_VSOCKETS` and `HW_RANDOM_VIRTIO` set to `y`, has neither `CONFIG_VSOCKETS_LOOPBACK` nor
`CONFIG_MODULES` set, its SHA-256 equals `CONFIG_SHA256`, and each file of `patches/` matches its
pin. With no module support every feature is built in and no module can load. With no vsock
loopback no process in the guest can reach the agent on port 52. `HW_RANDOM_VIRTIO` drives
Firecracker's entropy device, which every template attaches so the guest's random pool is ready
before the snapshot.

## Patches

`0001-power-off-and-halt-reset.patch` changes `arch/x86/kernel/reboot.c`. Firecracker ends a
microVM with exit code 0 when the guest resets through the keyboard controller, which a reboot
does under `reboot=k`. Upstream, power-off and halt stop the vCPUs instead and leave the VMM
running with a silent guest, which the daemon would read as `degraded`. With the patch
`native_machine_power_off` and `native_machine_halt` call `native_machine_restart`, so
`poweroff -f`, `halt -f` and `echo o > /proc/sysrq-trigger` end the VMM with exit code 0, as
`reboot -f` does.

Every file in `patches/` is named `NNNN-<name>.patch`. `PATCHES_SHA256` in `pins.conf` holds one
SHA-256 per file, in name order, separated by spaces. The build applies the patches in that order
with `patch -p1 --forward --fuzz=0` and stops if one does not apply. To add one, make it against
the pinned source with `a/` and `b/` paths, add its hash to `PATCHES_SHA256`, and keep its blank
context lines, each a single space, when an editor would strip them.

## The build

The build and `--make-config` run in `BUILD_IMAGE`, Ubuntu 24.04 pinned by digest, with every
package from the Ubuntu snapshot `APT_SNAPSHOT`, so the compiler is the same on every run. They
check the source tarball against `SOURCE_SHA256` and Firecracker's config against
`BASE_CONFIG_SHA256` before use, and keep both downloads in `dist/`. Both first copy the config
and `patches/` into `dist/in`, check those copies and mount them, so what the check reads, what
the container builds and what the record hashes are the same bytes. In the container the patches
apply before `olddefconfig`.

Docker runs the container on its own architecture: amd64 builds natively, arm64 (a Mac) builds
with Ubuntu's x86_64 cross compiler and its libc, so the toolchain probes behind `CC_CAN_LINK`
read the same. `BUGNET_KERNEL_PLATFORM=linux/amd64` forces amd64. Under emulation on an arm64
Mac, `cc1` segfaulted on 2026-12-04, so use the cross compiler there. Docker Desktop mounts only
the folders it shares, so keep the checkout under one of them, such as your home folder.

The build first runs `olddefconfig` and fails unless the config resolves to itself, the compiler's
`CONFIG_CC_VERSION_TEXT` line aside. On 2026-12-04 the config resolved to the same bytes natively
on amd64 (in CI) and with the cross compiler on arm64. A fixed `KBUILD_BUILD_USER`,
`KBUILD_BUILD_HOST`, `KBUILD_BUILD_VERSION` and `KBUILD_BUILD_TIMESTAMP` (`SOURCE_DATE`) keep the
build's time and machine out of the image. The cross build is still not the native build byte for
byte: on 2026-12-04 both carried the same version banner and lay 4,096 bytes apart. The kernel of
record is CI's, and a local build serves to try a config.

## The source and the config

The source is `linux-6.1.193.tar.xz` from kernel.org. Its SHA-256 is in kernel.org's
`sha256sums.asc`, signed by the checksum autosigner key
`B8868C80BA62A1FFFAF5FDA9632D3A06589DA6B1`, and the uncompressed tar is signed by Greg
Kroah-Hartman's key `647F28654894E3BD457199BE38DBBDC86092693E`. Both signatures were checked on
2026-12-04 before the pin was written. To move to a newer 6.1 release, check both again, then
change `KERNEL_VERSION`, `SOURCE_URL`, `SOURCE_SHA256` and `SOURCE_DATE` together.

The base is `microvm-kernel-ci-x86_64-6.1.config` from Firecracker v1.18.0 (commit `eaf83bb`),
the release the server runs. It already holds `NF_TABLES`, `NFT_CT`, `TUN`, `FUSE_FS`, `VMGENID`,
`VIRTIO_BALLOON`, `IP_PNP`, `VIRTIO_VSOCKETS` and `HW_RANDOM_VIRTIO`. `--make-config` appends the
options above, applies the patches, runs `olddefconfig`, writes the result and prints its hash
for `CONFIG_SHA256`. Against the base the
result turns on `NF_TABLES_INET`, which brings `NF_TABLES_IPV6`, and `NFT_REJECT`, which brings
`NFT_REJECT_INET`, `NFT_REJECT_IPV4` and `NFT_REJECT_IPV6`. Firecracker builds its CI kernels from
Amazon Linux's tree, so six symbols of its config do not exist upstream and drop out: `SYSGENID`,
`PTP_1588_CLOCK_VMCLOCK`, `AMAZON_DRIVER_UPDATES`, `NTFS_FS`, `CRYPTO_JITTERENTROPY_OSR` and
`DMA_PAGE_TOUCHING`. Of those only `SYSGENID` and `PTP_1588_CLOCK_VMCLOCK` were on, so a restored
guest learns of its restore through VMGenID alone. The rest of the config is Firecracker's.

## A kernel of record

CI builds the kernel of record. On a `kernel-<version>-<n>` tag the `kernel` job of
`.github/workflows/image.yml` runs `--check` and `--tag` with a read-only token, and keeps
`vmlinux-6.1-bugnet`, the resolved config and the record as one artifact named after the tag for
90 days. The `kernel-release` job then checks the vmlinux against the record and publishes both
as release assets of the tag, which is the kernel's durable home. It alone holds a token that
writes, and it builds nothing. A rerun of it fails once the release exists; delete the release
first.

```sh
git tag kernel-6.1.193-2 && git push origin kernel-6.1.193-2
gh release download kernel-6.1.193-2 -R bugnet-sh/bugnet-router -D /tmp/kernel-6.1.193-2
cd /tmp/kernel-6.1.193-2 && jq -r '.vmlinux_sha256 + "  vmlinux-6.1-bugnet"' \
    kernel-6.1.193-2.json | sha256sum -c -
```

Every consumer, a template build, the live tests and the host's release files, fetches the
vmlinux this way and checks it against the committed `builds/<tag>.json`. Commit the record from
the release as `builds/<tag>.json`. It holds five fields:

```json
{"source_sha256": "...", "config_sha256": "...", "patches_sha256": ["..."],
 "vmlinux_sha256": "...", "built_at": "..."}
```

Each hash is of a file the build read or wrote: the tarball, the mounted config, each mounted
patch in the order it applied, and the vmlinux. `kernel-6.1.193-1` came before patches and has no
`patches_sha256`. `vmlinux_sha256` is the kernel SHA-256 each template record and the image build
record carry (spec 4.3).

`kernel_test.go` fails without a record, and fails when the newest record's source, config or
patches differ from `pins.conf` and the files beside it. A change to those is done only once its
kernel of record is committed, so that test fails on the tagged commit until the record commit
that follows it.

Kernels of record:

- `kernel-6.1.193-1`, CI run 47261491613 on 2026-12-04, vmlinux SHA-256
  `43e7fd2b1bce6a67a6f0b8d547375d2f5e939d8c4389839e938d749ffaa388cd`. No patches, so power-off
  and halt leave the VMM running; templates do not use it. Its vmlinux is not a release asset.
- `kernel-6.1.193-2`, CI run 47283493496 on 2026-12-04, the power-off patch, vmlinux SHA-256
  `dd1233d780b51cea48746a1b9bfce289801e2b4919010087cdb07a8364e54437`, a release asset of its tag

## Checked on the server

Each kernel of record boots in the lab before templates use it. Raw Firecracker v1.18.0 boots the
Alpine lab rootfs with 1 vCPU and 256 MiB, and the lab agent answers on vsock port 52. In a copy of
that rootfs with Alpine's nftables 1.1.6 added, `nft -f` loads the `inet bugnet` table that
`run/internal/harden/rules.go` writes (resolvers, mail ports, deny ranges, the mining pool set and
both hooks) with exit 0, twice.

`kernel-6.1.193-1` on the self server, 2026-12-04, boot arguments `reboot=k panic=1 pci=off quiet
loglevel=1 8250.nr_uarts=0 init_on_free=1 init=/sbin/lab-init`:

| Check | Result |
|---|---|
| Agent answers | yes, 477 ms from spawn |
| `uname -r`, `uname -v` | `6.1.193`, `#1 SMP PREEMPT_DYNAMIC 2026-11-23` |
| `nft -f` of harden's table, twice | exit 0 and 0, 19 reject rules in `output` |
| `/dev/net/tun`, `fuse` in `/proc/filesystems` | present |
| VMGenID | the `vmgenid` ACPI driver holds `VMGENCTR:00` |
| `/proc/modules` | absent |
| The lab's old kernel, Firecracker CI 6.1.155 | `nft` exit 3 (no netlink), no `/dev/net/tun` |

`kernel-6.1.193-2` on the self server, 2026-12-04, against `kernel-6.1.193-1` as a control. Each
VM is a 1 vCPU, 512 MiB template restored under the jailer with `--new-pid-ns`, waited on by a
subreaper, with boot arguments `reboot=k panic=1 pci=off quiet loglevel=1 8250.nr_uarts=0
clocksource=kvm-clock init=/sbin/lab-init`. Times run from the guest command to the VMM's end:

| Guest command | `kernel-6.1.193-2` | `kernel-6.1.193-1` |
|---|---|---|
| `reboot -f` | exit 0 in 28 ms | exit 0 in 34 ms |
| `poweroff -f` | exit 0 in 27 ms | no exit in 15 s, the VMM alive |
| `halt -f` | exit 0 in 27 ms | no exit in 15 s, the VMM alive |
| `echo o > /proc/sysrq-trigger` | exit 0 in 26 ms | no exit in 15 s, the VMM alive |
| `echo c > /proc/sysrq-trigger`, a panic | exit 0 in 1.02 s | exit 0 in 1.02 s |

With `kernel-6.1.193-2` the template booted cold to the agent in 272 ms, and each restored VM
answered before its command. Firecracker logged `Vmm is stopping` and `exit_code=0` for every
row with exit 0. Host signals ended both kernels' VMMs alike.
