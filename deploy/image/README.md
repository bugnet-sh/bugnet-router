# The Bugnet base image

One definition builds the image every provider starts from (CP 19). `setup-image.sh` is the one
script. The Dockerfile runs it for E2B and Koyeb, and a builder sandbox runs it for boxd and Boat.

| File | What it holds |
|---|---|
| `VERSION` | The image version, such as `2026.11.1` |
| `pins.conf` | Every pin, `KEY=VALUE` lines, no secret |
| `Dockerfile` | The pinned base image, the payload and `setup-image.sh build --target oci` |
| `setup-image.sh` | `build`, `finish`, `self-etc` and `probe`, run as root |
| `self-base.sh` | The self provider's base disk from a pushed image, its push and its record |
| `build.sh` | The payload, its scan, the OCI build, the image scan, the push and the record |
| `inputs.sha256` | The hash of every input and the version it was taken at |
| `builds/` | One JSON record per channel and version, committed |

## Building

```sh
make -C ../bugnet-run build
deploy/image/build.sh --channel dev --ca ~/path/bugnet-egress-v1.crt
```

The CA file is named `bugnet-egress-v<N>.crt`, stays outside every repository, and its SHA-256 is
the pin `CA_SHA256_<CHANNEL>_V<N>` in `pins.conf`. `--no-push` stops after the image scan. The
payload holds `setup-image.sh`, `pins.conf`, `VERSION`, the `bugnet-run` build and each CA.
`BUGNET_LOCAL_TAG` replaces the local tag `bugnet-base:<version>-<channel>`, and the container
tests give each build a tag of its own.

## sbx-server

From 2026.12.1 every target (OCI, E2B, boxd, Boat and self) holds `sbx-server`, which the HF adapter
runs as each Job's PID 1. `setup-image.sh` downloads the build the pins `SBX_SERVER_VERSION`,
`SBX_SERVER_SHA256_AMD64` and `SBX_SERVER_URL_AMD64` name, HF's public bucket and the same build
`hf.sbx_server = "fetch"` downloads at boot, checks it with `fetch_checked` and installs it at
`/usr/local/lib/bugnet/sbx-server`, owned by root, mode 0755. The manifest records its SHA-256 as
`sbx_server_sha256.amd64`. With `hf.sbx_server = "baked"` a Job's command checks that file
against `hf.sbx_server_sha256` with `sha256sum -c` and execs it, with no download. The router
refuses `baked` while `images.hf.version` is older than 2026.12.1, so the switch comes with the
first such build's digest in `images.hf.ref`.

## Inputs and versions

The inputs are `Dockerfile`, `setup-image.sh`, `pins.conf`, `../e2b/template.ts` and
`../e2b/build.ts`. `make image-inputs` rewrites `inputs.sha256` once `VERSION` moved, or while no
`builds/<channel>-<VERSION>.json` exists. After a version's first build an input change needs a
new `VERSION`, and `TestImageInputsNeedANewVersion` fails until `make image-inputs` ran.

## Never in the image

No key, token or password of Bugnet's or a provider's, no CA key, no `/etc/bugnet/gate.key`,
`egress.token`, `secrets.env` or `ssh/`, no host keys and no firewall rules. Three scans enforce
it: the payload scan, the image scan in `build.sh` and the nightly leak test.

## Artifacts on each provider

One image, four artifacts (CP 19.5). E2B builds a template per size from the OCI digest, Koyeb
pulls the digest at each deploy, boxd saves a snapshot per size and Boat saves one snapshot.
Only the controller builds, since every step calls a provider or the registry with a key.

| Provider | Artifact | Built by | A create names it as |
|---|---|---|---|
| E2B | `bugnet-<v>-<size>`, `bugnet-dev-<v>-<size>` | `deploy/e2b` | The template |
| Koyeb | The OCI digest | Nothing more | `docker.image` |
| boxd | `bugnet-<channel>-<v>-<size>` | `bugnet-dev image build` | `spec.base.snapshot` |
| Boat | `bugnet-<channel>-<v>` | `bugnet-dev image build` | `from` |

`<v>` is the version with dashes. Each artifact name is refused when it exists, since a second
save would replace an artifact live sandboxes may need.

### Build, check and roll out

1. `deploy/image/build.sh --channel dev --ca FILE` makes the payload and the OCI image, and starts
   `builds/dev-<version>.json` with the digest.
2. `scripts/image.sh build e2b|boxd|boat|koyeb --channel dev`, one provider at a time. Each adds
   its refs to the record. Boat asks for its image key at `Boat image key:` with echo off. The key
   lives in memory only, joins the scan's needles, and the founder revokes it afterwards.
3. `scripts/image.sh check e2b boxd koyeb boat --channel dev` starts fresh sandboxes from each
   artifact and prints the settings block of one that passes. A failing artifact is deleted.
4. `scripts/live-test.sh --suite image e2b boxd koyeb boat` runs IMG1 to IMG10 and the rows of
   each provider.
5. Paste each passing provider's block into the router's settings, add the version at the front
   of `images.accept`, and restart one replica at a time. A provider whose rows fail stays on its
   own image and out of `images.accept` until CP question 25 is answered.
6. Watch a day of canaries and `image_version` on the start samples, then drop the old version
   from `images.accept`.

The Bugnet boxd org holds no org-level variables or secrets, and every Boat builder is `noEnv`.

### Retire and roll back

Rolling back puts the previous version's blocks back from its record and restarts. To retire:
`scripts/image.sh retire <provider> --version V`. It reads `BUGNET_OPERATOR_TOKEN`, asks
`ListImageUse`, and refuses while the version is on `images.accept`, any ready or terminating
placement runs on it, or a placement became ready on it in the last hour. Keep the current and
the previous version per channel, which is at most 4 Boat saved snapshots. Registry tags stay.

### The self base disk

The self provider boots each image version from an ext4 base disk on Bugnet's own server (spec
4.2). CI's `self-base` job makes it on a disposable runner right after the `build` job pushed the
image, so nothing from the image runs on the server outside a jailed VM:

1. `self-base.sh --channel C --image <digest>` runs `setup-image.sh finish --target self` in a
   container of the image with `--network none`. It writes `/etc/resolv.conf` with the two
   resolvers of `SELF_RESOLVERS`, `/etc/hostname` reading `bugnet` and the `/etc/hosts` line
   `127.0.1.1 bugnet`, links `/sbin/bugnet-init` to `bugnet-run`, deletes the SSH host keys and
   `random-seed`, empties `/etc/machine-id`, leaves `/tmp` empty and 1777, and rewrites the
   manifest with target `self`.
2. It scans the result as `build.sh` scans every image, exports the tree and extracts it as root
   with every owner, mode and file capability.
   A container mounts its own resolver, name and hosts, so `setup-image.sh self-etc` writes the
   three files into the tree again, and the tree is checked for every item of step 1.
3. `mke2fs -t ext4 -d <tree>` makes the base, gzip compresses it, and `oras` (pinned by
   `ORAS_VERSION` and `ORAS_SHA256_AMD64`) pushes the gzip to `SELF_REPOSITORY` as
   `<version>-<channel>`, one blob of type `SELF_MEDIA_TYPE`.
4. The record gains `self.digest` (the blob's), `self.base_sha256`, `self.blob_sha256`,
   `self.kernel_sha256`, the guest kernel of `deploy/host/pins.conf` the templates must boot, and
   `self.os` and `self.tools` from the tree's manifest, which `[images.self]` in the router's
   settings copies.

On the server, `scripts/image.sh build self --channel C` runs over admin SSH: `bugnet-hostctl
image pull` fetches the blob by its digest as `bnimage` and checks both SHA-256, the core copies
the base into a read-only file of root's while it hashes it again, then `bugnet-hostctl template
build` boots each size from it with no network and snapshots it. One pull runs at a time. The
record's `self.templates` gains each size's memory and non-zero bytes.
`scripts/image.sh check self` clones each template twice and fails when two clones read the same
random bytes, machine id, boot id or host key, or when a clone's `/tmp`, hostname or hosts line is
wrong. `scripts/image.sh retire self --version V` removes a version's templates once no create
uses them, and its base once no VM of the version is left. `BUGNET_SELF_SSH` holds the ssh
arguments, `-i ~/.ssh/bugnet_sandbox -o BatchMode=yes bugnet@62.210.129.131` by default, and
`--dry-run` prints each command for the server instead of running it.

A snapshot loads only on the Firecracker that took it, so each template records its Firecracker
version and the server takes only templates of the Firecracker it runs. After a Firecracker
upgrade the version's templates read not ready until they are built again, which needs the
version retired first or a new image version.

### The build record

`builds/<channel>-<version>.json` holds `version`, `channel`, `inputs_sha256`, `runner_sha256`,
`oci.ref`, and a section per provider: `e2b.templates` (name, size and id), `boxd.refs` (size to
snapshot), `koyeb.ref` and `boat.ref`, each with the `os` and `tools` that `image check` measured,
and `self` with `digest`, `base_sha256`, `blob_sha256`, `kernel_sha256`, the guest manifest's `os`
and `tools`, and `templates` (each size's `mem_bytes` and `non_zero_bytes`).
It names no secret.
