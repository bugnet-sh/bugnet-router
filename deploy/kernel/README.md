# The self provider's guest kernel

Every `self` microVM boots this kernel (spec 4.1). It is Firecracker's 6.1 microVM config, as
pinned in `pins.conf`, built on the kernel.org 6.1 long-term source, with the nftables options
`bugnet-run harden` needs. A kernel change means new templates.

| File | What it holds |
|---|---|
| `pins.conf` | Source URL and hash, config hash, Firecracker's base config, container, snapshot |
| `config-6.1-bugnet` | The full resolved config the build uses |
| `build.sh` | `--check`, `--make-config` and the build |
| `builds/<tag>.json` | One record per `kernel-*` tag, committed |
| `kernel_test.go` | Tests of `--check`, the pins, the records and the CI job |

## Commands

```sh
deploy/kernel/build.sh --check          # the options below and the config's pin, no Docker
deploy/kernel/build.sh --make-config    # rewrites config-6.1-bugnet from Firecracker's config
deploy/kernel/build.sh                  # builds dist/out/vmlinux-6.1-bugnet
deploy/kernel/build.sh --tag kernel-6.1.193-1   # also writes builds/kernel-6.1.193-1.json
```

`--check` prints `ok` or `fail` per item and exits 1 on any `fail`. It passes only when the config
has `CONFIG_NF_TABLES`, `NF_TABLES_INET`, `NFT_CT`, `NFT_REJECT`, `NFT_REJECT_INET`, `TUN`,
`FUSE_FS`, `VMGENID`, `VIRTIO_BALLOON`, `IP_PNP` and `VIRTIO_VSOCKETS` set to `y`, has neither
`CONFIG_VSOCKETS_LOOPBACK` nor `CONFIG_MODULES` set, and its SHA-256 equals `CONFIG_SHA256`. With
no module support every feature is built in and no module can load. With no vsock loopback no
process in the guest can reach the agent on port 52.

The build and `--make-config` run in `BUILD_IMAGE`, Ubuntu 24.04 pinned by digest, with every
package from the Ubuntu snapshot `APT_SNAPSHOT`, so the compiler is the same on every run. They
check the source tarball against `SOURCE_SHA256` and Firecracker's config against
`BASE_CONFIG_SHA256` before use, and keep both downloads in `dist/`. Docker runs the container on
its own architecture: amd64 builds natively, arm64 (a Mac) builds with Ubuntu's x86_64 cross
compiler and its libc, so the toolchain probes behind `CC_CAN_LINK` read the same.
`BUGNET_KERNEL_PLATFORM=linux/amd64` forces amd64, under emulation on an arm64 host.

The build first runs `olddefconfig` and fails unless the config resolves to itself, the compiler's
`CONFIG_CC_VERSION_TEXT` line aside. On 2026-12-04 the config resolved to the same bytes natively
on amd64 and with the cross compiler on arm64. A fixed `KBUILD_BUILD_USER`, `KBUILD_BUILD_HOST`,
`KBUILD_BUILD_VERSION` and `KBUILD_BUILD_TIMESTAMP` (`SOURCE_DATE`) keep the image's bytes free of
the build's time and machine.

## The source and the config

The source is `linux-6.1.193.tar.xz` from kernel.org. Its SHA-256 is in kernel.org's
`sha256sums.asc`, signed by the checksum autosigner key
`B8868C80BA62A1FFFAF5FDA9632D3A06589DA6B1`, and the uncompressed tar is signed by Greg
Kroah-Hartman's key `647F28654894E3BD457199BE38DBBDC86092693E`. Both signatures were checked on
2026-12-04 before the pin was written. To move to a newer 6.1 release, check both again, then
change `KERNEL_VERSION`, `SOURCE_URL`, `SOURCE_SHA256` and `SOURCE_DATE` together.

The base is `microvm-kernel-ci-x86_64-6.1.config` from Firecracker v1.18.0 (commit `eaf83bb`),
the release the server runs. It already holds `NF_TABLES`, `NFT_CT`, `TUN`, `FUSE_FS`, `VMGENID`,
`VIRTIO_BALLOON`, `IP_PNP` and `VIRTIO_VSOCKETS`. `--make-config` appends the options above, runs
`olddefconfig`, writes the result and prints its hash for `CONFIG_SHA256`. Against the base the
result turns on `NF_TABLES_INET`, which brings `NF_TABLES_IPV6`, and `NFT_REJECT`, which brings
`NFT_REJECT_INET`, `NFT_REJECT_IPV4` and `NFT_REJECT_IPV6`. Firecracker builds its CI kernels from
Amazon Linux's tree, so six symbols of its config do not exist upstream and drop out: `SYSGENID`,
`PTP_1588_CLOCK_VMCLOCK`, `AMAZON_DRIVER_UPDATES`, `NTFS_FS`, `CRYPTO_JITTERENTROPY_OSR` and
`DMA_PAGE_TOUCHING`. Of those only `SYSGENID` and `PTP_1588_CLOCK_VMCLOCK` were on, so a restored
guest learns of its restore through VMGenID alone. The rest of the config is Firecracker's.

## A kernel of record

CI builds the kernel of record. The `kernel` job of `.github/workflows/image.yml` runs on a
`kernel-<version>-<n>` tag, runs `--check` and `--tag`, and keeps `vmlinux-6.1-bugnet`, the
resolved config and the record as one artifact named after the tag for 90 days.

```sh
git tag kernel-6.1.193-1 && git push origin kernel-6.1.193-1
gh run download <run id> -R bugnet-sh/bugnet-router -n kernel-6.1.193-1 -D /tmp/kernel-6.1.193-1
```

Commit the record from the artifact as `builds/<tag>.json`. It holds four fields:

```json
{"source_sha256": "...", "config_sha256": "...", "vmlinux_sha256": "...", "built_at": "..."}
```

`vmlinux_sha256` is the kernel SHA-256 each template record and the image build record carry
(spec 4.3). Keep the vmlinux beside the host's release files, since the artifact expires, and check
it against the record wherever it is copied.

## Checked on the server

A lab boot with this kernel proves it before templates use it: raw Firecracker boots the Alpine lab
rootfs and its agent answers on vsock port 52, and in a copy of that rootfs with nftables added,
`nft -f` of the `inet bugnet` table `run/internal/harden/rules.go` writes loads with exit 0.
