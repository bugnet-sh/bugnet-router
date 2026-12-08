# Production runbook

How to deploy and redeploy Bugnet by hand, in order, with what each command prints. Commands come
from the scripts beside this file, the Payments and website deploy notes, and the commands run in
the production deploy of 2026-11-09. Where a command is adapted from one of those, the text names
the form it follows. [README.md](README.md) explains why each piece is built the way it is; this
file is the order of operations.

Production is one VPS: Hostinger, Ubuntu 26.04.1 on x86_64, 1 vCPU, about 4 GB RAM, 48 GB disk,
`62.72.21.74` and `2a02:4780:c:ab47::1`. It is also the test VPS that fronts the Mac on the
`*.dev.bugnet.sh` names ([tunnel.md](tunnel.md)). The `self` provider's CPU sandboxes run on a
second machine, Bugnet's own server `62.210.129.131`, which section 13 covers.

Placeholders used below: `<v>` a version, `<old>` the version before it, `<admin>` the admin
login on the VPS. A path marked *workspace* is in the private Bugnet workspace, not in this
repository.

## Owners

Owners are agent sessions, and a session's name changes when it restarts. When this file says
"Ask <owner>", the fact is not written down anywhere yet: ask the session that owns the area now.

| Area | Owns | Session on 2026-11-16 | Earlier names |
| --- | --- | --- | --- |
| Router | Router, edges, egress, sessions and secrets roles, `ship.sh`, `deploy.sh`, `check.sh`; the self host and `ship-host.sh` (section 13) | bugnet-e3 | bugnet-d7, bugnet-ad |
| Payments | Payments and `vps-install.sh` | bugnet-81 | bugnet-22, bugnet-77 |
| Gateway | MCP gateway, the x402 index, the bridge `@bugnet/mcp`, the secret page | bugnet-07 | bugnet-ea, bugnet-4b |
| Website | The website `bugnet.sh` and the session page | bugnet-a8 | bugnet-7f, bugnet-17 |
| Demo | Demo filming; the founder sets production freezes | none | bugnet-65 |

## Live versions on 2026-12-08

| Part | Version |
| --- | --- |
| bugnet-router, bugnet-edges, bugnet-run, bugnet-proto | release `20261208-0357-2d042eb`: `2d042eb`, `109942f`, `ac0bee3`, `2f51e36` (deployed 2026-12-08 04:00:50Z from `deploy/prod` in `lanes/c1`, the cut: `providers = ["self", "boat", "e2b", "boxd", "lium"]`, and `[images] accept = ["2026.12.1"]` keeps boat, e2b and boxd out of every new start and quote, so every CPU start goes to `self`; previous `20261207-0901-7a7d9ca`, the `self` adapter in no list; payment windows with migration 00031 since `20261201-0854-d38d9c4`, `max_window = "24h"` from the cut; GPU on Lium since `20261117-1724-d81e4a5`) |
| Self daemon (`bugnet-host`, on `62.210.129.131`) | `20261208-0315-79cbdb5` (section 13); previous `20261207-2218-e7f2b63` |
| Gateway | `8e64c44` (deployed 2026-12-01 05:49Z with internal `deploy/gateway/deploy.sh`; pay link fixes; payment windows on since 2026-12-01 15:44Z, `[payments] windows = true`) |
| Payments | `bee1e54` (`release/2026-12-01`, deployed 2026-12-01 15:38Z; order minutes, `[router] minutes_claim` on) |
| Website | `625f94a` (`bugnet-website@20261208T040638Z-625f94a`, live 2026-12-08 04:06:48Z; previous `20261207T032636Z-001665f`) |
| Secret page | `cf4988b` (bugnet-gateway) |
| Session page | `58e9754` (bugnet-website `packages/session-page/release/58e9754/dist`, installed 2026-11-10 14:23) |
| Bridge | `@bugnet/mcp` 0.1.3 on npm |
| Base image | `self`: `2026.12.1` (five templates on the self host); boat, e2b and boxd: `2026.11.3` (E2B templates `bugnet-2026-11-3-2x2`, `-4x8`), accepted for no new start since the cut |

## 1. What runs where

Every port is on `127.0.0.1` unless it says otherwise. HAProxy splits TCP 443 by SNI
([names.toml](names.toml)) and passes the raw TLS on with PROXY v2.

| Service | Unit | Port | Public host |
| --- | --- | --- | --- |
| Admin SSH | the system's SSH server | `:2222` | `62.72.21.74:2222`, admins only |
| SNI split | `haproxy` | `:443`, `:2201` SSH gateway, `:2200` dev SSH | every name below |
| Edge | `bugnet-edge@<v>` | 8443, `:80` redirect, metrics 9101 | `preview.bugnet.sh`, `*.preview.bugnet.sh`, `transfer.bugnet.sh`, `hooks.bugnet.sh` |
| Secrets route | `bugnet-secrets@<v>` | 8445, metrics 9104 | `secrets.bugnet.sh` |
| Sessions role | `bugnet-sessions@<v>` | 8448, metrics 9105 | `sessions.bugnet.sh` |
| SSH gateway | `bugnet-ssh@<v>` | 2223, metrics 9102 | `ssh.bugnet.sh:2201` (`ssh.providers` is empty) |
| Egress | `bugnet-egress@<v>` | 9443, metrics 9103 | `egress.bugnet.sh` |
| Router API | `router-api@<v>` | 8080, stats 8082 | none |
| Router worker | `router-worker` | 8081 | none |
| Certificates | `bugnet-certs.timer` | none | keeps `*.preview.bugnet.sh` |
| Payments | `bugnet-payments@<v>` | 8447 internal, 8450 site, 8449 x402 signer | `pay.bugnet.sh` through the website |
| MCP gateway | `bugnet-gateway@<v>` | 8444 TLS front, 8787 plain (local checks) | `mcp.bugnet.sh` |
| x402 crawl | `bugnet-x402-crawl@<v>.timer` | none | none |
| Website (Caddy) | `bugnet-website@<v>` | 8446 | `bugnet.sh`, `www.bugnet.sh`, `pay.bugnet.sh`, `bugnet.org`, `www.bugnet.org` |
| Postgres | `postgresql` | socket only | none |
| Valkey | `valkey-server` or `redis-server` | `/run/valkey/valkey.sock` only | none |

- The website's Caddy sends `/api/stats/payments*` to 8450 (Payments) and other `/api/stats*` to
  8082 (router stats). Both must answer.
- Files: binaries in `/opt/bugnet/<router|edge|ssh|egress|certs|run>/<v>/` with a `current`
  link, Payments in `/opt/bugnet/payments/<v>`, the gateway in `/opt/bugnet/gateway/<v>`, the
  website in `/opt/bugnet/website/<v>`, settings in `/etc/bugnet/`, keys in `/etc/bugnet/keys/`.
- The dev front (tunnel user, dev backends 18443 to 19443, port 2200) shares this VPS.
- `bugnet-nft.service` holds the loopback rule for 9443 since 2026-11-17 (founder pick 3a), and
  `check.sh loopback` proves it.
- Router backups: `bugnet-router-backup.timer` every night at 03:15 UTC, and `deploy.sh` before
  every deploy (founder pick 2a, section 5.7).
- The `self` daemon runs on `62.210.129.131`, not on this VPS. The router reaches it on 7443 and
  the edges on 443 (section 13.1).

**Ports differ from the README.** README sections 7 and 11 say admin SSH on 22 and the SSH
gateway on 2222: that was the plan for a separate production server. Production is the test VPS,
so [site.toml](site.toml) wins: admin SSH on 2222, the SSH gateway on 2201.

### 1.1 Feature switches in production (2026-12-08)

A change to any of these is a commit to [config/router.toml](config/router.toml) and a ship (5.6),
or, for Payments and the gateway, a release of that service.

| Switch | State | Where |
| --- | --- | --- |
| Placement providers | self, boat, e2b, boxd (the cut, 2026-12-08 04:00:50 UTC: every new CPU start and quote goes to `self`, see the next row); lium for GPU packages alone (since 2026-11-17) | `router.toml` `providers`, `gpu_order = ["lium"]` |
| Accepted images | `2026.12.1` only, with `local` and `lium` exempt: boat, e2b and boxd lack it, so `/monitor` lists them as kept out and they take no new start or quote; sandboxes already on them run out their time. Rollback lever: `accept = ["2026.11.3"]` with `exempt = ["local", "lium", "boat", "boxd"]`, shipped, then wait until `bugnet-dev image use --provider self` reads 0 | `[images] accept`, `exempt` |
| Self host | the daemon on `62.210.129.131:7443`, gates through `h1.hosts.bugnet.sh`, 512 VMs at most by count (memory admission is the real gate), lifetime 24 hours 7 minutes; section 13 | `[self]`, `[[self.sizes]]`, `[images.self]`; `self_client_key` credential |
| GPU (Lium) | 8 single-GPU sizes T4 to H100, 3 pods at most, never secrets, previews or SSH; the Lium balance pays every run and must cover each pod's time to removal and each slot's sold window, at least 15 minutes each. From the windows release one start can prepay up to `max_gpu_window` (110 minutes): about $17.40 with no pod and $34 with three H100 windows running (F1). The founder chose no top-up on 2026-12-01, which means `max_gpu_window = "10m"` at the ship, GPU windows off and today's 15 minutes | `[lium]`, `[[lium.sizes]]`, `[images.lium]`; `LIUM_API_KEY`, `LIUM_SSH_SEED` in `router.env` |
| Previews | self, boat, e2b, boxd | `[previews] providers` |
| Sealed secrets and x402 | self, boat, e2b, boxd (x402 pays only on a provider listed here) | `[secrets] providers` |
| SSH into a sandbox | off: no provider | `[ssh] providers = []` |
| x402 | on in the router, the gateway and Payments | `[x402] enabled`; gateway `[x402]`; Payments `[x402]` |
| x402 shared hosts | none: the 13 reviewed services each have their own host | `[x402] allowed_shared_hosts`, written from `/etc/bugnet/router-x402-index.json` |
| Prices | official cost + 10%, a live quote held 45 minutes; `self` at the founder's rates (12.1 b): 900 micros a vCPU-hour and 700 a GiB-hour, at least 1000 micros a start, window or extension, with no boot overhead (small-10m and medium-10m 1000, large-10m 1534, xlarge-10m 2001 on 2026-12-08) | `[pricing]`, `[pricing.overhead]`, `[self]` |
| Start windows | one payment buys 10 minutes to 24 hours of a CPU package since the cut (`max_window = "24h"`, decision 12.5 c; 120 minutes from 2026-12-01), priced by the same rule over the window. GPU windows stay off (`max_gpu_window = "10m"`, F1, see the Lium row): a GPU start stays 10 minutes until a Lium top-up and a settings ship raise it to 110. Payments `minutes_claim` and the gateway's `[payments] windows` are on since 2026-12-01 | `[pricing] max_window`, `max_gpu_window` |
| Hedged starts | off (pricing D5) | `[hedge] enabled = false` |
| Warm pools | none | no `[pools]` table |
| Reserve | built; the gateway never calls it | none |
| Traces | off in the router and the gateway | no `[traces]` table |
| Provider webhooks | off | no `[hooks]` table |
| Loopback rule for egress 9443 | on since 2026-11-17: haproxy and the router only (pick 3a) | `bugnet-nft.service`; `check.sh loopback` |
| Router backups | the database and `/etc/bugnet/keys` every night at 03:15 UTC and before each deploy, encrypted with age (pick 2a) | `bugnet-router-backup.timer`; section 5.7 |
| Payments `[router]` claims | on: `get_order`, `check_payer`, `token_payer_claims`, `allowance_claim`, `token_issued_at`, `fee_claim` (since 2026-11-14 01:19 UTC), `minutes_claim` (since 2026-12-01 15:38 UTC) | `/etc/bugnet/payments.toml` `[router]` |
| Paying by address (deposits) | on since 2026-11-12 | `/etc/bugnet/payments.toml` `[deposits]` |

## 2. First-time server setup

### 2.1 Done by hand once (founder)

On 2026-11-07 the founder made, on the VPS:

1. An admin user with sudo, who logs in with the Mac's deploy key.
2. Admin SSH on port 2222 only.
3. ufw left inactive. `deploy.sh` turns it on later.

The commands typed on 2026-11-07 were not recorded. The result, read on the VPS on 2026-11-16:

- Admin user `bugnet` (uid 1000), password locked, key login only.
  `/etc/sudoers.d/bugnet` holds `bugnet ALL=(ALL) NOPASSWD:ALL`, so `sudo -n` works.
- `/etc/ssh/sshd_config` line 35: `Port 2222`. `ssh.socket` and `ssh.service` are both active.
- Effective settings (`sudo sshd -T`): `passwordauthentication yes` and `permitrootlogin yes`.
  `50-cloud-init.conf` sets `PasswordAuthentication yes`, and sshd keeps the first value it
  reads, so the later `60-cloudimg-settings.conf` `no` loses. Root has a password and no
  authorized keys. Turning password login off is a decision for the founder (2026-11-16).

`ship.sh` calls plain `ssh` and `scp`, so the Mac must offer the deploy key without flags. In the
2026-11-09 deploy, two small wrapper scripts named `ssh` and `scp`, first in `PATH`, ran
`/usr/bin/ssh` and `/usr/bin/scp` with `-i <deploy key> -o IdentitiesOnly=yes -o BatchMode=yes`.

Check from the Mac, as that deploy did. It prints `ssh-ok` with no password prompt:

```sh
ssh -p 2222 <admin>@62.72.21.74 'echo ssh-ok'
```

### 2.2 Users and packages: made by the scripts

| Script | Installs |
| --- | --- |
| `deploy.sh` (router) | `haproxy postgresql ufw curl openssl` and `valkey-server` (or `redis-server` where the release has no valkey package); users `bugnet-router bugnet-edge bugnet-secrets bugnet-sessions bugnet-ssh bugnet-egress bugnet-certs`, group `valkey`; Postgres roles and databases `bugnet_router`/`bugnet` and `bugnet_payments`/`bugnet_payments` |
| `vps-install.sh` (Payments) | Node 26 at `/usr/bin/node` (NodeSource), pnpm 12.6.0, user `bugnet-payments` |
| Website README | Caddy from its apt repository, user `bugnet-website` |

The gateway user is made by hand. `check.sh` fails while a user in `site.toml`'s
`gateway_users` does not exist, so make it before the first router deploy. The line the
2026-11-09 deploy ran:

```sh
sudo useradd --system --no-create-home --home-dir /var/lib/bugnet-gateway \
    --shell /usr/sbin/nologin bugnet-gateway
```

### 2.3 The Mac

`ship.sh` builds from four checkouts side by side: `bugnet-router`, `bugnet-edges`, `bugnet-run`,
`bugnet-proto`. It needs Go, `make`, `git`, `ssh` and `scp`. Payments and the gateway need Node 26
and pnpm 12.6.0.

## 3. DNS

All of `bugnet.sh` is at Cloudflare. Every record is **DNS only (grey cloud)**: HAProxy needs
the raw TLS, and Cloudflare's proxy would cap uploads at 100 MB, cut long connections and read
every request.

### 3.1 Import the production records

1. Open https://dash.cloudflare.com, click **bugnet.sh**, then **DNS, Records, Import and
   Export, Import DNS records**.
2. Choose the zone file below (also kept as `docs/founder-decisions/bugnet-sh-production.zone`,
   *workspace*).
3. Make sure **Proxy imported DNS records is unchecked**, then click **Import**.
4. The list gains 26 records (12 names with A and AAAA, plus 2 CAA), all grey. Click any orange
   cloud to switch it to DNS only.

```text
$ORIGIN bugnet.sh.
$TTL 300
@           300 IN A     62.72.21.74
@           300 IN AAAA  2a02:4780:c:ab47::1
www         300 IN A     62.72.21.74
www         300 IN AAAA  2a02:4780:c:ab47::1
preview     300 IN A     62.72.21.74
preview     300 IN AAAA  2a02:4780:c:ab47::1
*.preview   300 IN A     62.72.21.74
*.preview   300 IN AAAA  2a02:4780:c:ab47::1
transfer    300 IN A     62.72.21.74
transfer    300 IN AAAA  2a02:4780:c:ab47::1
secrets     300 IN A     62.72.21.74
secrets     300 IN AAAA  2a02:4780:c:ab47::1
sessions    300 IN A     62.72.21.74
sessions    300 IN AAAA  2a02:4780:c:ab47::1
hooks       300 IN A     62.72.21.74
hooks       300 IN AAAA  2a02:4780:c:ab47::1
ssh         300 IN A     62.72.21.74
ssh         300 IN AAAA  2a02:4780:c:ab47::1
egress      300 IN A     62.72.21.74
egress      300 IN AAAA  2a02:4780:c:ab47::1
mcp         300 IN A     62.72.21.74
mcp         300 IN AAAA  2a02:4780:c:ab47::1
pay         300 IN A     62.72.21.74
pay         300 IN AAAA  2a02:4780:c:ab47::1
preview     300 IN CAA   0 issue "letsencrypt.org"
preview     300 IN CAA   0 issuewild "letsencrypt.org; validationmethods=dns-01"
```

Check from the Mac a few minutes later, with the `dig +short <name> A` form the 2026-11-09
deploy used. It prints `62.72.21.74`:

```sh
dig +short transfer.bugnet.sh A
```

The 16 dev records (`*.dev.bugnet.sh`) were imported on 2026-11-08 from
`docs/founder-decisions/cloudflare-test-vps-records.txt` (*workspace*) and stay.

### 3.2 bugnet.org

`bugnet.org`'s DNS is at Spaceship (`launch1.spaceship.net`), not Cloudflare. `names.toml` sends
`bugnet.org` and `www.bugnet.org` to the website backend, whose Caddy gets their certificate
through the split and redirects every path to `https://bugnet.sh`.

- `bugnet.org` has A `62.72.21.74` and AAAA `2a02:4780:c:ab47::1`, and already answers with a
  301 to `https://bugnet.sh`.
- `www.bugnet.org` had no records on 2026-11-09 (`dig @launch1.spaceship.net`). The founder adds
  A `62.72.21.74` and AAAA `2a02:4780:c:ab47::1` at Spaceship (bugnet-d7 reminded him). Caddy
  retries the certificate by itself once the name resolves.

### 3.3 The DNS token (once per server)

`bugnet-certs` proves control of `bugnet.sh` by DNS-01 for the `*.preview.bugnet.sh` wildcard.
This VPS has had its token since 2026-11-08. For a new server:

1. https://dash.cloudflare.com/profile/api-tokens, **Create Token**, **Edit zone DNS**, **Use
   template**.
2. **Zone Resources:** Include, Specific zone, `bugnet.sh`.
3. **Client IP Address Filtering:** Is in, `62.72.21.74` and `2a02:4780:c:ab47::1`.
4. **Continue to summary**, **Create Token**, copy it once.
5. On the VPS:

   ```sh
   sudo install -d -m 0755 /etc/bugnet
   sudo install -m 0600 /dev/null /etc/bugnet/certs.env
   sudoedit /etc/bugnet/certs.env
   ```

   Type one line, `CF_DNS_API_TOKEN=` and the token. Never paste it anywhere else.
6. Check: `sudo ls -l /etc/bugnet/certs.env` shows `-rw-------` and `root root`.

## 4. Keys and public values

No private value appears in this file, in chat, or on screen. Private values are made on the
VPS, copied between files with `grep >>` (never printed), and edited with `sudoedit`.

### 4.1 Public values

| Public value | What it is | Where it goes | Print it again |
| --- | --- | --- | --- |
| `ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJ5Uj5xh80oFhcYJCELNpDMzCVBjPg+RXdw/Dw6D0iK2` | The SSH gateway's host key. It must never change | `config/router.toml` `ssh.host_keys` | `ship.sh --keys` output |
| `izQzPuN7A8R6WyD4+wT2h1lMf7VnvlsJU1gFWapvi1k=` | Box key `k1`: the bridge and the secret page seal secrets to it, egress opens them | `config/router.toml` `secrets.box_public_keys`; pinned in bugnet-gateway `packages/seal/src/pinned.ts` | `ship.sh --keys` output |
| The router event public key | Checks the events the router signs for Payments | Payments `[router] event_public_key` (`vps-install.sh --event-key`) | `sudo bugnet-ops pubkey --event` |
| `loAtatGXwc4DPBvSFHHjSShoEDhB/eam3sZCFuYHzHw=` | Payments' order token public key: the router checks order tokens with it | `config/router.toml` `order_token_public_key` | `vps-install.sh --pubkeys` |
| `AxsYqFSYfxJKJgj8iTCJhVWLi1mphAx6Sh3cMLMdqyyr` | Payments' fee payer, pays Solana fees | `config/router.toml` `wallets.facilitator_addresses`; fund 0.3 SOL | `--pubkeys` (`fee_payer=`) |
| `4JJ6XsUTFKQSCdJ6Qo8AQENvexWLtm5uHLeinbv4AScD` | The founder's cold wallet, the payment recipient. Its key never touches the server | Payments `[solana] recipient` (`--recipient`) | `--pubkeys` (`recipient=`) |
| `GWYeTu1JdQFJJGDx4Lobqka13iNxJk4qfvvWdJ2tDuqd` | Payments' hot refund wallet | fund $25 USDC | `--pubkeys` (`refund=`) |
| `DG9LtTcLRYgKHCvDkoxd4DcVLfCndQFFBnzVf8ACmwzA` | Payments' x402 allowance wallet, pays x402 sellers | Payments `[x402] allowance_wallet` (set by the script); fund $0.01 USDC | `--pubkeys` (`allowance=`) |
| `/etc/bugnet/egress-ca.pem` | The egress CA certificate sandboxes trust | `secrets.ca_cert_file`; the provider images | the file |
| `/etc/bugnet/internal-ca.pem`, `egress-x402-client.pem`, `payments/x402-server.pem` | x402 mTLS between egress and the Payments signer | installed by `deploy.sh mtls` | the files |

The wallet addresses are as printed on 2026-11-09; confirm with `--pubkeys` before funding.

### 4.2 Private files, by name only

- `/etc/bugnet/keys/`: `ssh_host_ed25519_key`, `egress-ca.key`, `egress_box_k1`,
  `egress-x402-client.key` (root 0600, reach services only as systemd credentials).
- `/etc/bugnet/<name>.env` (root 0600): `router`, `edge`, `secrets-route`, `sessions`, `ssh`,
  `egress`, `certs`, `payments`, `gateway`. The names each holds: README section 6.
- On the Mac: the x402 internal CA key in `~/.local/state/bugnet-dev/mtls`.
- With the founder: the cold wallet key, the Cloudflare token, the provider API keys, the Helius
  RPC key.

`bugnet-router-backup.timer` backs up `/etc/bugnet/keys/` with the router's `bugnet` database
every night, encrypted to a key that lives only on the Mac,
`~/.config/bugnet/router-backup.agekey` (section 5.7). The backups stay on the VPS: no off-VPS
copy is on record, so losing the server loses them too. Losing `egress-ca.key` means rebuilding the
base image and the E2B templates; losing `egress_box_k1` means a new gateway pin, bridge and
secret page (below). Losing the Mac's backup key makes every backup unreadable: keep a copy of it
off the Mac.

A new box key means a new gateway pin, then a new bridge and secret page, before the router lists
it (bugnet-gateway `CONTRIBUTING.md`, Sealing keys).

## 5. Router, edges, sessions, secrets and egress

One `ship.sh` run ships all of them: it builds `router-api`, `router-worker`, `bugnet-dev`,
`bugnet-edge` (also the secrets and sessions roles), `bugnet-egress`, `bugnet-ssh`,
`bugnet-certs` and the `bugnet-run` runner, renders the HAProxy maps, copies the bundle to
`~/bugnet-deploy/<v>/` on the VPS and runs `deploy.sh` there.

### 5.1 Before every ship

1. **Freeze.** Ask the founder whether a filming freeze is on. During one, no restart and no
   redeploy.
2. **Ship from `lanes/c1`.** Production ships from branch `deploy/prod` in the four checkouts of
   the workspace's `lanes/c1` (`router`, `edges`, `run`, `proto`), and `ship.sh` is run from
   `lanes/c1/router`. Fast-forward each `deploy/prod` to the commit you mean to ship, then push
   it. The integration branch `feat/router-v1-rest` in the canonical checkouts must be that commit
   or behind it. A stale sibling broke production once (section 11.1).
3. **Clean trees.** Commit everything. `ship.sh` builds what is checked out.
4. **Head check.** Run `deploy/vps/ship.sh --check-heads` first: it checks the four checkouts and
   builds nothing. Every ship runs the same check, prints one line per checkout and stops on a
   mismatch: a checkout with an `origin/deploy/prod` must sit exactly on it, and every checkout
   must contain the canonical checkout's `HEAD`. `--allow-mixed` ships anyway with a warning;
   use it only as a last resort.
5. **Proto first for windows.** The windows release reads `PricePackageRequest.minutes` and the
   `PackageOption` window fields, which came in with proto b9e2fd9. `lanes/c1/proto` `deploy/prod`
   (0ef6c07 until then) must first fast-forward to the proto `feat/router-v1-rest` head that holds
   b9e2fd9, and be pushed, or `ship.sh --check-heads` fails. Run `go vet ./...` in
   `lanes/c1/edges` after it.

### 5.2 First time only

In the order the 2026-11-09 deploy followed. On the Mac, in `router`, unless a step says
the VPS:

1. Keys, made on the VPS:

   ```sh
   deploy/vps/ship.sh --keys <admin>@62.72.21.74
   ```

   It prints, after the build and copy lines:

   ```text
   deploy.sh: made the SSH gateway's host key, which must never change (DP 15.5)
   deploy.sh: made the egress CA
   deploy.sh: made the box key k1
   deploy.sh: wrote the router's secrets and tokens to /etc/bugnet/router.env

   Public values for the hand-offs (DP 15.5, Task 39 step 7):
     router ssh.host_keys:            ssh-ed25519 AAAA...
     router secrets.box_public_keys:  { id = "k1", key = "..." }
                                      and to the gateway team, to pin in the bridge and page
     Payments router.event_public_key: <base64>
     egress CA certificate:           /etc/bugnet/egress-ca.pem (public; scp it to the Mac for the image)

   Still to add by hand, with sudoedit (names only, README.md "Secrets"):
     E2B_API_KEY in /etc/bugnet/router.env
     ...
   Back up /etc/bugnet/keys off the VPS, encrypted. The SSH host key must never change.
   ```

   Paste the first two values into `config/router.toml` and commit. Send the event key to
   Payments (section 6.2) and the box key to bugnet-ea.

2. Provider keys, on the VPS. Add `E2B_API_KEY`, `BOAT_API_KEY`, `BOXD_API_KEY` and
   `BUGNET_GITHUB_TOKEN`, one `NAME=value` a line, no quotes, no comment after a value:

   ```sh
   sudoedit /etc/bugnet/router.env
   ```

3. Postgres, on the VPS. `vps-install.sh` needs Postgres, which only the router's deploy
   installs, and the router's deploy refuses to start without Payments' `order_token_public_key`.
   The 2026-11-09 deploy broke that loop by installing Postgres by hand first:

   ```sh
   sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q postgresql
   ```

   The router's first deploy takes it over: it adds its settings and replaces `pg_hba.conf` and
   `pg_ident.conf` with its own, which also let `bugnet-payments` in.

4. Payments. Install it (6.1, 6.2), put `order_token_public_key` and the fee payer (in
   `wallets.facilitator_addresses`) into `config/router.toml`, and commit.

5. x402 mTLS. The 2026-11-09 deploy made the CA on the Mac:

   ```sh
   go run ./cmd/bugnet-dev mtls init --out ~/bugnet-mtls
   deploy/vps/ship.sh --mtls ~/bugnet-mtls <admin>@62.72.21.74
   rm -rf ~/bugnet-mtls
   ```

   Expected on the VPS:

   ```text
   deploy.sh: appended BUGNET_X402_TLS_KEY to /etc/bugnet/payments.env
   deploy.sh: installed the x402 mTLS files and deleted this copy of both keys
   ```

   The CA key stays in `~/.local/state/bugnet-dev/mtls` on the Mac.

6. Page bundles (5.5).

7. The gateway user (section 2.2), then ship (5.3). After the ship, start Payments (6.2 step 5)
   and install the gateway (7.2).

### 5.3 Ship

```sh
deploy/vps/ship.sh <admin>@62.72.21.74
```

`ship.sh` takes port 2222 from `site.toml`. The version defaults to
`<UTC date>-<bugnet-router short commit>`. Expected output, in order:

```text
bugnet-proto <path> deploy/prod <commit> expected origin/deploy/prod <commit> ok
bugnet-run <path> deploy/prod <commit> expected feat/router-v1-rest <commit> or later ok
bugnet-edges <path> deploy/prod <commit> expected origin/deploy/prod <commit> ok
bugnet-router <path> deploy/prod <commit> expected origin/deploy/prod <commit> ok
ship.sh: building linux/amd64 binaries
ship.sh: rendering the HAProxy and bugnet-certs files from names.toml and .../deploy/vps/site.toml
ship.sh: copying the bundle to <admin>@62.72.21.74:bugnet-deploy/<v> over port 2222
ship.sh: running on the VPS: cd ~/bugnet-deploy/<v> && sudo ./deploy.sh <v> ./bin
deploy.sh: backing up the database and /etc/bugnet/keys before the deploy
router-backup.sh: wrote /var/backups/bugnet-router/router-<UTC stamp>.tar.age (<N> bytes)
deploy.sh: postgres takes peer logins on its socket only
deploy.sh: <valkey-server|redis-server>.service listens on /run/valkey/valkey.sock only
deploy.sh: installed <v> under /opt/bugnet
deploy.sh: haproxy serves 443, 2200 and 2201
deploy.sh: ufw already allows TCP 80 443 2200 2201 2222 alone
deploy.sh: only haproxy and the router may connect to 127.0.0.1:9443
deploy.sh: migrating the database with router-api <v>
deploy.sh: starting router-api@<v>
deploy.sh: starting bugnet-edge@<v>
deploy.sh: starting bugnet-secrets@<v>
deploy.sh: starting bugnet-sessions@<v>
deploy.sh: starting bugnet-ssh@<v>
deploy.sh: starting bugnet-egress@<v>
deploy.sh: stopping router-api@<old>, which drains on its own
... one stopping line per unit ...
deploy.sh: running check.sh
check.sh: ok only bugnet-router opens the data stores, users: haproxy and the services bugnet-gateway
check.sh: ok pool_max_conns 48 is at least the workers' floor of 36
check.sh: ok no unit failed
check.sh: ok every service answers /readyz
check.sh: ok only haproxy and the router may connect to 127.0.0.1:9443
check.sh: ok the newest router backup is router-<UTC stamp>.tar.age
check.sh: ok egress payments_timeout 3s is above Payments' sign_timeout 2s
check.sh: ok x402 ports, files and settings checked
check.sh: ok the stats feed answers on 8082
deploy.sh: deployed <v>
```

- **Read the first four lines before the build ends.** All four must be the head you meant, with
  no `(uncommitted changes)`. If not, press Ctrl-C. With the head check of 5.1 step 4 merged,
  these four lines become one line per checkout ending in `ok` or in what differs, and a
  mismatch stops the ship before the build.
- The last line must be `deployed <v>`. Anything else means the deploy failed.
- On the first deploy, `ufw allows TCP 80 443 2200 2201 2222 and denies the rest, UDP 443
  included` replaces the `already` line, and `issuing the first wildcard pair into ...` can take a
  few minutes.
- `deploy.sh` stops before changing anything when a key, an env name or
  `order_token_public_key` is missing, and lists each under `deploy.sh: missing, see README.md
  "First deploy":`.
- A new instance that never gets ready stops every new instance; the old ones keep serving:
  `deploy.sh: <unit>@<v> never became ready, so every new instance stopped and the old ones
  serve`.
- Old instances drain on their own: edge 5 min, secrets and sessions 1 min, egress 5 min,
  router-api up to 31 min, SSH gateway up to 2 h. `router-worker` restarts.

Copy without running, then run the printed command on the VPS yourself:

```sh
deploy/vps/ship.sh --copy-only <admin>@62.72.21.74
```

### 5.4 Check

On the Mac. It answers with a `strict-transport-security` header:

```sh
curl -sI https://preview.bugnet.sh/
```

On the VPS, any time. Each check prints `check.sh: ok ...`; a failure prints
`check.sh: FAIL ...` and exits 1:

```sh
sudo /opt/bugnet/check.sh
sudo /opt/bugnet/check.sh x402
```

Names: `all`, `stores`, `pool`, `units`, `ready`, `loopback`, `backup`, `x402`, `timeouts`,
`stats`.

### 5.5 Page bundles

The secrets route and the sessions role each read their page once, at start (bugnet-edges
`internal/secretsroute/handler.go`, `internal/sessionsroute/bundle.go`). Until a bundle arrives,
`deploy.sh` serves a placeholder page.

| Page | Owner | Build | On the VPS |
| --- | --- | --- | --- |
| Session page | Website | bugnet-website `packages/session-page/release/<commit>/dist`; live `58e9754` (installed 2026-11-10 14:23) | `/srv/bugnet/session-page/` |
| Secret page | Gateway | `pnpm --filter @bugnet/secret-page build` in bugnet-gateway; live `cf4988b` | `/srv/bugnet/secrets-page/` |

A new bundle ships with the next router and edges redeploy, so the sessions role restarts once.
The live folder also holds four macOS `._` files from the 2026-11-10 copy; nothing serves them.
Run `find <folder> -name '._*' -delete` on the Mac before copying a bundle.

Copy, as the 2026-11-09 deploy did. On the Mac, one `scp` per page you copy:

```sh
ssh -p 2222 <admin>@62.72.21.74 'rm -rf ~/pages && mkdir -p ~/pages'
scp -q -r -P 2222 <session bundle folder> <admin>@62.72.21.74:pages/session-page
scp -q -r -P 2222 <secret page folder> <admin>@62.72.21.74:pages/secrets-page
```

On the VPS, as the admin. A page that was not copied is skipped:

```sh
for p in session-page secrets-page; do
    [ -d ~/pages/$p ] || continue
    sudo sh -c "rm -rf /srv/bugnet/$p && cp -R $HOME/pages/$p /srv/bugnet/$p &&
        chown -R root:root /srv/bugnet/$p && chmod -R a+rX,go-w /srv/bugnet/$p"
done
```

On a running server, restart the role whose page changed. The sessions line is README's; the
secrets line is the same form:

```sh
sudo systemctl restart 'bugnet-sessions@*'
sudo systemctl restart 'bugnet-secrets@*'
```

### 5.6 Settings and operator commands

- Settings live in `config/`. A change is a commit and a ship, never an edit on the VPS.
  `deploy.sh` keeps the previous copy of each changed file in `/etc/bugnet/previous/`.
- `allowed_shared_hosts` in `[x402]` is written by `deploy.sh x402-index --router`, never by
  hand (section 7.1).
- E2B is in `secrets.providers` since 2026-11-10, when its templates got the production egress
  CA. A rebuilt template must bake the same CA, or E2B leaves that list again.
- `[pricing] max_window = "10m"` turns start windows off for every CPU package, and
  `max_gpu_window = "10m"` for every GPU package, with a settings ship and no release. A start
  of a package's own minutes sells as before, and a windowed order is refused and refunded.
- `config/mining-pools.txt` is the list `harden` blocks, installed as
  `/etc/bugnet/mining-pools.txt`. Refresh it about monthly: run `deploy/vps/mining-pools.py` on
  the Mac, read what it printed, commit, and ship. Add or remove pool hosts in
  `config/mining-pool-hosts.txt`. The script leaves out any address inside Cloudflare's,
  CloudFront's or Fastly's ranges.
- Operator commands run as `bugnet-router` with the router's environment, printing no secret:

  ```sh
  sudo bugnet-ops wallet show <payer>
  sudo bugnet-ops pubkey --event
  ```

### 5.7 Backups and restore

`bugnet-router-backup.timer` runs `bugnet-router-backup.service` every night at 03:15 UTC, up to
15 minutes later, an hour after the Payments backup; a night the server was off runs at the next
boot. `deploy.sh` runs the same backup before it changes anything, so every migration has a
backup from just before it, and a failed backup stops the deploy with nothing changed. The
service runs `/usr/local/lib/bugnet/router-backup.sh` ([router-backup.sh](router-backup.sh)) as
root:

- `pg_dump --format=custom bugnet` as `postgres`, checked with `pg_restore --list`;
- that dump (`database.dump`) and `/etc/bugnet/keys/` (`keys/`) as one tar, encrypted with age to
  the public key in `/etc/bugnet/router-backup-recipients.txt`
  ([config/router-backup-recipients.txt](config/router-backup-recipients.txt));
- `/var/backups/bugnet-router/router-<UTC stamp>.tar.age`, mode `0600`, in a `root:root 0700`
  folder. The newest 14 stay. A failed run exits non-zero and leaves no partial file.

The private key is `~/.config/bugnet/router-backup.agekey` on the Mac, made on 2026-11-17, and
never on the server: nothing on the VPS can read a backup. The env files are not in a backup;
`/etc/bugnet/router.env` and the other env files must be made again on a new server
(section 5.2). To change the key, put the new public key in the recipients file, commit and ship;
backups made before still need the old key.

Check:

```sh
systemctl list-timers bugnet-router-backup.timer
sudo /opt/bugnet/check.sh backup                      # ok the newest router backup is ...
sudo journalctl -u bugnet-router-backup -o cat -n 20  # router-backup.sh: wrote ... (N bytes)
sudo systemctl start bugnet-router-backup.service     # one now
```

**Read a backup (Mac).** On the VPS, copy one out for the admin user; it stays encrypted:

```sh
sudo install -o bugnet -m 0600 /var/backups/bugnet-router/router-<stamp>.tar.age ~/
```

Then on the Mac:

```sh
scp -P 2222 bugnet@62.72.21.74:router-<stamp>.tar.age .
mkdir router-<stamp> && age -d -i ~/.config/bugnet/router-backup.agekey router-<stamp>.tar.age |
    tar -x -C router-<stamp> -f -
pg_restore --list router-<stamp>/database.dump | head
```

**Restore a key.** Copy the one file back, `root:root 0600`, and restart the units that load it
as a credential (`bugnet-egress@`, `bugnet-ssh@`): a ship does that.

**Restore the database.** Only for a broken database or a migration that went wrong, and only
with the founder's go. The router's rows written after the backup are lost: placements, orders it
saw and refunds it asked Payments for. Payments keeps its own records, so the Payments owner
compares orders and refunds after the backup's time before the router starts again. On the VPS,
with `database.dump` copied to the admin user's home:

```sh
sudo runuser -u postgres -- createdb -O bugnet_router bugnet_restoring
sudo runuser -u postgres -- pg_restore --exit-on-error --single-transaction \
    -d bugnet_restoring < ~/database.dump
sudo systemctl stop router-worker.service 'router-api@*'
sudo runuser -u postgres -- psql -c 'alter database bugnet rename to bugnet_before_<stamp>' \
    -c 'alter database bugnet_restoring rename to bugnet'
cd ~/bugnet-deploy/<current> && sudo ./deploy.sh <current> ./bin
```

The kept database `bugnet_before_<stamp>` has no `pg_hba.conf` line, so only `postgres` opens it.
The ship migrates the restored database to the current schema and starts the router. Drop the kept
database once nothing in it is needed: `sudo runuser -u postgres -- dropdb bugnet_before_<stamp>`.
Shred `database.dump` on both machines afterwards.

## 6. Payments

Payments runs as `bugnet-payments@<v>` from `/opt/bugnet/payments/<v>`, with
`/etc/bugnet/payments.toml` (no secrets) and `/etc/bugnet/payments.env` (root 0600). Full notes:
bugnet-payments `deploy/README.md`. Start order: the router first, then Payments.

### 6.1 Build and copy the release tarball (Mac)

In a `payments` checkout at the release commit, with `../proto` beside it:

```sh
pnpm install --frozen-lockfile
pnpm build
v=$(git rev-parse --short HEAD)
# On macOS, without these tar adds hidden ._ metadata files that unpack on Linux as real files
COPYFILE_DISABLE=1 tar --no-mac-metadata --no-xattrs -czf "bugnet-payments-$v.tgz" \
    dist migrations config vendor patches deploy package.json pnpm-lock.yaml pnpm-workspace.yaml
tar tzf "bugnet-payments-$v.tgz" | grep -c '/\._\|^\._'
```

The last line must print `0`. Any other number: rebuild (section 11.3). bugnet-22 keeps built
tarballs in `~/.local/state/bugnet-paid/release/`.

Copy the tarball, and on a first install the gateway release's
`packages/gateway/src/x402/index.json`, the way the 2026-11-09 deploy did:

```sh
ssh -p 2222 <admin>@62.72.21.74 'mkdir -p ~/bugnet-payments-release'
scp -q -P 2222 "bugnet-payments-$v.tgz" <gateway release>/packages/gateway/src/x402/index.json \
    <admin>@62.72.21.74:bugnet-payments-release/
```

On the VPS, take `vps-install.sh` from the same tarball. Every `vps-install.sh` line below runs
in this folder:

```sh
cd ~/bugnet-payments-release
tar -xzf bugnet-payments-<v>.tgz deploy/vps-install.sh
```

### 6.2 First install

On the VPS, after `ship.sh --keys` (so `/etc/bugnet/router.env` exists) and after Postgres
(5.2 step 3):

```sh
sudo bash deploy/vps-install.sh bugnet-payments-<v>.tgz \
    --recipient 4JJ6XsUTFKQSCdJ6Qo8AQENvexWLtm5uHLeinbv4AScD \
    --event-key <router event public key> \
    --router-url http://127.0.0.1:8080 \
    --index index.json
```

`http://127.0.0.1:8080` is router-api's address and also the script's default. It prints
addresses and names only:

```text
== installing Node 26
== installing pnpm 12.6.0
== node v26..., pnpm 12.6.0
== created user bugnet-payments
== unpacking <v> into /opt/bugnet/payments/<v>
== installing packages
== created role bugnet_payments
== created database bugnet_payments
== added to /etc/postgresql/<n>/main/pg_hba.conf: local   bugnet_payments   bugnet_payments   peer map=bugnet
== added to /etc/postgresql/<n>/main/pg_ident.conf: bugnet bugnet-payments bugnet_payments
== generating any missing keys in /etc/bugnet/payments.env (addresses only)
added=<the names it generated>
<one name=address line per generated wallet>
== BUGNET_PAYMENTS_ROUTER_TOKEN copied from /etc/bugnet/router.env
== wrote /etc/bugnet/payments.toml
== installed the x402 index from index.json
== bugnet-payments@<v> enabled, not started (run --start once the settings are complete)
== public values (no secrets)
order_token_public_key=...
fee_payer=...
refund=...
allowance=...
recipient=4JJ6XsUTFKQSCdJ6Qo8AQENvexWLtm5uHLeinbv4AScD
== next: fund the wallets, set BUGNET_SOLANA_RPC_URL in /etc/bugnet/payments.env (sudoedit), run --mtls, then --start
```

The four Postgres lines appear only before the router's first deploy; after it, the role,
database and lines already exist. Without `--index`, the script writes an empty index instead
(`wrote an empty x402 index; pass --index ...`). The script drops the generated
`BUGNET_RECIPIENT_KEY`: the recipient is the cold wallet.

Then, in order:

1. **Router values.** `order_token_public_key` and `fee_payer` go into `config/router.toml`
   (section 5.2 step 4). `sudo bash deploy/vps-install.sh --pubkeys` prints them again.
2. **Fund the wallets (founder).** From the founder's own wallet, on Solana mainnet:
   - `fee_payer`: 0.3 SOL. Boot refuses below 0.1 SOL.
   - `refund`: $25 USDC.
   - `allowance`: $0.01 USDC.
   - The recipient's USDC account must already exist.

   The Payments README creates missing USDC accounts with `pnpm cli keys fund
   --create-refund-ata`, `--create-allowance-ata` and `--create-recipient-ata <address>`. How
   they were run against the keys on the VPS: Ask bugnet-22.
3. **RPC URL.** A Helius free plan (https://dashboard.helius.dev/signup?plan=free). Add the line
   `BUGNET_SOLANA_RPC_URL=https://mainnet.helius-rpc.com/?api-key=<KEY>`:

   ```sh
   sudoedit /etc/bugnet/payments.env
   ```

4. **mTLS.** `ship.sh --mtls` (5.2 step 5) installs both halves: Payments' server certificate and
   `BUGNET_X402_TLS_KEY`, and egress's client pair, which the router's deploy needs.
   `vps-install.sh --mtls <staging dir>` installs only Payments' half, so it does not replace
   `ship.sh --mtls`.
5. **Start**, once the router is deployed:

   ```sh
   sudo bash deploy/vps-install.sh --start
   ```

   Expected: `== bugnet-payments@<v> is up on 8447 and 8450`. It refuses to start and names each
   gap (`/etc/bugnet/payments.env has no <NAME>`, `missing <file>`, `fill the <...> values in
   /etc/bugnet/payments.toml`).

`BUGNET_PAYMENTS_TOKEN`, which Payments generated, goes to the gateway in 7.2 (First time,
step 4).

### 6.3 Upgrade

On the Mac, build and copy the new tarball (6.1). On the VPS, with that release's
`vps-install.sh`:

```sh
cd ~/bugnet-payments-release
tar -xzf bugnet-payments-<new>.tgz deploy/vps-install.sh
sudo bash deploy/vps-install.sh bugnet-payments-<new>.tgz
sudo bash deploy/vps-install.sh --start
```

Expected from `--start`:

```text
== stopped bugnet-payments@<old>.service
== bugnet-payments@<new> is up on 8447 and 8450
```

Two versions cannot share the ports, so `--start` stops the old one first. Meanwhile egress
answers `payments_unavailable`. Existing keys, `payments.toml` and the index are kept.

### 6.4 Check

```sh
curl -fsS http://127.0.0.1:8447/healthz
curl -fsS http://127.0.0.1:8450/healthz
journalctl -u "bugnet-payments@<v>" -o cat | grep '"level":"alarm"'
sudo /opt/bugnet/check.sh x402
```

A failed boot check is one log line, `"msg":"boot check failed"`, whose `reason` names the fix.
Operator commands (`pcli`): Payments README section 8. x402 incidents: its section 11.

## 7. Gateway release and the x402 index

### 7.1 The reviewed x402 index

`packages/gateway/src/x402/index.json` in the gateway release is the one reviewed list of x402
services. Payments, the router and the gateway each keep a copy, updated in this order (x402
spec 7.16, Payments README section 10, gateway `CONTRIBUTING.md`, README section 9):

1. Payments, then `SIGHUP`.
2. The router's `allowed_shared_hosts`, which rolls router-api.
3. The gateway release.

On a first install Payments takes the index with `--index` (6.2), because `deploy.sh
x402-index` needs a deployed router; after the router's first deploy, run step 2 below. For a
new index later, copy the release's `index.json` to the VPS as `~/index.json`, then:

```sh
sudo ~/bugnet-deploy/<v>/deploy.sh x402-index ~/index.json
sudo ~/bugnet-deploy/<v>/deploy.sh x402-index --router ~/index.json
```

`<v>` is the router version deployed now. Expected:

```text
deploy.sh: Payments has the index; run x402-index --router next, then deploy the gateway
deploy.sh: provider <p>, on the providers= line of /etc/bugnet/deployed but not in /etc/bugnet/router.toml, has no live placement
deploy.sh: router.toml: allowed_shared_hosts = [...]
deploy.sh: starting router-api@<v>_r<timestamp>
deploy.sh: stopping router-api@<v>, which drains on its own
check.sh: ...
```

A broken file stops at the first command and changes nothing. Later router deploys keep the line,
generated from `/etc/bugnet/router-x402-index.json`. The `--router` step runs the deploy's
provider guard first, from `/`. The `provider <p>` line comes once for each provider that only the
`providers=` line of `/etc/bugnet/deployed` names, which a deploy that dropped it kept there; with
none, the guard prints nothing. While such a provider still has live placements, or they cannot be
counted, the step stops before any change, since its roll would stop the old router-api that
reaches them, and says so on the same kind of line. Fix forward first (10.1).

Index now (2026-11-16): the gateway index of 13 services (unchanged from `400d608` to `4ef8d70`) (sha256 `8428c2db…3750`) is in
all three. Payments took it on 2026-11-14. The router's copy went in with the
`20261116-0541-99efd3d` ship: `/etc/bugnet/router-x402-index.json` was installed before
`ship.sh`, so the deploy wrote `allowed_shared_hosts = []` (no service shares a host) and
router-api restarted once.

### 7.2 Install or upgrade the gateway

The release is a self-contained esbuild bundle, no `node_modules`: a folder holding `deploy/`
(the units) and `packages/gateway/` (`dist/main.js`, `dist/x402-crawl.js`, `package.json`,
`src/x402/index.json`). bugnet-gateway `CONTRIBUTING.md` "Building a release" builds it with
`deploy/release.sh`. It needs Node 26 at `/usr/bin/node`, which the Payments install puts there.

Since 2026-11-16 one command rolls a release out: `deploy/gateway/deploy.sh` in the private
`internal` repo (its `README.md` beside it), which stops on any failure, keeps the index order
(7.1) and can roll back. The steps below are the manual form, for a first install or by hand.

The gateway binds 8444 and 8787 without port sharing, so two versions cannot run at once. An
upgrade stops the old version first, and `mcp.bugnet.sh` is down for the few seconds between the
two commands of Every release step 4.

**Copy the release** (first time and every release), as the 2026-11-09 deploy did. On the Mac:

```sh
ssh -p 2222 <admin>@62.72.21.74 'rm -rf ~/gw && mkdir -p ~/gw'
scp -q -r -P 2222 <release folder> <admin>@62.72.21.74:gw/release
```

The first time, also copy the settings, `docs/mcp-gateway/gateway-production.toml`
(*workspace*):

```sh
scp -q -P 2222 <workspace>/docs/mcp-gateway/gateway-production.toml \
    <admin>@62.72.21.74:gw/gateway.toml
```

First time only, on the VPS:

1. `mcp.bugnet.sh` resolves to the VPS (section 3). The gateway gets its certificate by
   TLS-ALPN-01 through HAProxy's passthrough.
2. User `bugnet-gateway` (section 2.2).
3. Settings, owner `root:bugnet-gateway`, mode 0640:

   ```sh
   sudo install -o root -g bugnet-gateway -m 0640 ~/gw/gateway.toml /etc/bugnet/gateway.toml
   ```

4. Secrets. Create the file once, root 0600, then copy each value in without printing it. These
   lines follow README section 6's `grep >>` form, with a guard so a rerun changes nothing that
   is already set. `BUGNET_QUOTE_KEY` is a new random value, made the way the 2026-11-09 deploy
   made it (`openssl rand -base64 32`):

   ```sh
   sudo sh -c '[ -f /etc/bugnet/gateway.env ] ||
       install -o root -g root -m 0600 /dev/null /etc/bugnet/gateway.env'
   sudo sh -c 'grep -q "^BUGNET_INTERNAL_TOKEN=." /etc/bugnet/gateway.env ||
       grep "^BUGNET_INTERNAL_TOKEN=" /etc/bugnet/router.env >> /etc/bugnet/gateway.env'
   sudo sh -c 'grep -q "^BUGNET_PAYMENTS_TOKEN=." /etc/bugnet/gateway.env ||
       grep "^BUGNET_PAYMENTS_TOKEN=" /etc/bugnet/payments.env >> /etc/bugnet/gateway.env'
   sudo sh -c 'grep -q "^BUGNET_QUOTE_KEY=." /etc/bugnet/gateway.env ||
       printf "BUGNET_QUOTE_KEY=%s\n" "$(openssl rand -base64 32)" >> /etc/bugnet/gateway.env'
   sudo ls -l /etc/bugnet/gateway.env
   sudo cut -d= -f1 /etc/bugnet/gateway.env
   ```

   The `ls` line must show `-rw-------` and `root root`. The last line prints the names only:
   `BUGNET_INTERNAL_TOKEN`, `BUGNET_PAYMENTS_TOKEN`, `BUGNET_QUOTE_KEY`. Optional, with
   `sudoedit`: `GITHUB_TOKEN` and `HF_TOKEN`, read access to public data only.

Every release, on the VPS:

1. Install the copied release and its units, with the lines the 2026-11-09 deploy ran
   (`${v:?}` stops the line when `v` is empty):

   ```sh
   v=<v>
   sudo install -d -o root -g root -m 0755 /opt/bugnet/gateway
   sudo sh -c "rm -rf /opt/bugnet/gateway/${v:?} && cp -R $HOME/gw/release /opt/bugnet/gateway/$v"
   sudo chown -R root:root /opt/bugnet/gateway/$v
   sudo chmod -R a+rX,go-w /opt/bugnet/gateway/$v
   sudo install -o root -g root -m 0644 /opt/bugnet/gateway/$v/deploy/bugnet-gateway@.service \
       /opt/bugnet/gateway/$v/deploy/bugnet-x402-crawl@.service \
       /opt/bugnet/gateway/$v/deploy/bugnet-x402-crawl@.timer /etc/systemd/system/
   sudo systemctl daemon-reload
   ```

2. The index (7.1), steps 1 and 2, when the release changed it.
3. The first time, start it (as the 2026-11-09 deploy did) and skip step 4:

   ```sh
   sudo systemctl enable --now bugnet-gateway@<v> bugnet-x402-crawl@<v>.timer
   ```

4. An upgrade: stop the old version, then start the new one. The crawl timer moves the way
   `CONTRIBUTING.md` says, the new one on, then the old one off:

   ```sh
   sudo systemctl disable --now bugnet-gateway@<old>
   sudo systemctl enable --now bugnet-gateway@<v>
   sudo systemctl enable --now bugnet-x402-crawl@<v>.timer
   sudo systemctl disable --now bugnet-x402-crawl@<old>.timer
   ```

5. Check on the VPS, then from the Mac. `is-active` prints `active`, and both `curl` lines
   answer 200:

   ```sh
   systemctl is-active bugnet-gateway@<v>
   curl -fsS http://127.0.0.1:8787/healthz
   ```

   ```sh
   curl -fsS https://mcp.bugnet.sh/healthz
   ```

   If the new version is not `active`, go back at once (10.3).

## 8. Website

Owner: bugnet-7f, who runs every website deploy. Runbook: `internal/deploy/website/README.md`
(*workspace*): Caddy setup, `deploy.sh --dry-run` first, `BUGNET_DEPLOY_PORT=2222`, roll back.
The router side it needs is already in place: the `names.toml` lines for `bugnet.sh`,
`www.bugnet.sh`, `pay.bugnet.sh`, `bugnet.org` and `www.bugnet.org`, and `backend website` on
`127.0.0.1:8446`. `pay.bugnet.sh` is served by the website's Caddy, which ends TLS and proxies to
Payments on 8450.

## 9. npm: `@bugnet/mcp`

The bridge is bugnet-gateway's `packages/bridge`, published as `@bugnet/mcp` (version 0.1.2 on
gateway `main`). Its `prepack` builds `dist/main.js` and refuses a development box key. Founder
steps:

1. An npm account with 2FA, and the npm org `bugnet` (made 2026-11-09).
2. Log in:

   ```sh
   npm login
   ```

3. In bugnet-gateway at the release commit, in `packages/bridge`, a dry run (bugnet-ea ran one
   before each bridge release; `--dry-run` is the flag added to the publish line), then the
   publish:

   ```sh
   pnpm publish --access public --dry-run
   pnpm publish --access public
   ```

4. **The staged-review hold.** npm listed a stray `0.0.0-stage` version beside 0.1.0 on
   2026-11-09. What holds a publish for review and how to release it: Ask bugnet-ea.

## 10. Rollback

### 10.1 Router, edges, sessions, secrets, egress

Every shipped bundle stays in `~/bugnet-deploy/<version>/` on the VPS, and
`/etc/bugnet/deployed` holds `current=<v>`, `previous=<old>` and, from bundles that carry the
provider guard, `providers=<every provider a router may serve>`: the last deploy that passed
`check.sh` narrows it to its list, keeping a dropped provider a router may still reach, and a
deploy that failed once it began installing its configs leaves its own list added.
Deploy the old bundle again; it rolls every unit and puts back that version's settings:

```sh
cd ~/bugnet-deploy/<old> && sudo ./deploy.sh <old> ./bin
```

The last line must be `deploy.sh: deployed <old>`. A version that is already running gets a fresh
instance named `<old>_r<timestamp>`.

A deploy that drops a provider stops before any change while that provider has a live placement, and
so does `x402-index --router` for a provider only the `providers=` line names. Only a deploy that
drops a provider and passes `check.sh` waits: it says so, waits until at least 40 s have passed
since its roll on `/proc/uptime` (the old router-api's stats feed may hold its listener open 10 s,
and a start it took may try a dropped provider for the saga's 30 s), or counts at once and says so
when `check.sh` ran past that, then warns and keeps the provider on the `providers=` line when it
has a live placement, while any placement is still placing, or when a count fails. A deploy that
drops nothing never waits. Either way, fix forward: put the provider back in `config/router.toml`
and ship that, so the router can reach and end those placements, then drop it again once they have
ended. The next deploy counts them again. A start the old router-api abandoned at exit is failed by
router-worker, whose sweep reaches a dropped provider while its key is still in `router.env`, and
otherwise logs each sandbox it may have left there to delete by hand.

Across a database migration: the old bundle's `deploy.sh` runs the old `router-api migrate`,
which applies nothing, because goose skips versions newer than the ones it ships. The old code
then runs on the newer schema. That is safe while every migration since `<old>` only adds tables,
columns or indexes, or drops a constraint (00025 drops two CHECK constraints). Before rolling
back, read the Up halves:

```sh
git -C lanes/c1/router diff <old commit>..<new commit> -- migrations/
```

If one drops or renames a column or table, or adds `NOT NULL` without a default, do not roll
back; ship a fix forward. Never run a Down migration in production.

Two more rules hold once `self` sells (spec 8.2). Section 13.3 gives the steps:

- From the cut (stage 1), never roll back to a bundle whose settings lack `self` while `self` has
  live placements. That router could not exec in, extend, reconcile or destroy those sandboxes,
  their deadline ends would never finish and no refund would be judged. The guard above refuses
  such a deploy, but a bundle older than the guard has none: the guard first ships in the router
  release that carries the `self` adapter (self-host plan Task 30).
- From stage 5, when the boat, e2b and boxd accounts are closed and `deploy.sh drop-keys` has
  taken their keys out of `router.env`, never roll back below the stage 3 bundle. Older bundles
  list those providers, and their deploy stops on the missing keys.

Before rolling the router back below the windows release, turn Payments `[router] minutes_claim`
off and wait for it to be live. A router before that release refuses every token that carries
`minutes`, so each windowed start would be refused after payment and wait for Payments' unredeemed
refund. Its migration 00031 only adds the table `price_window_quotes`, so the rollback itself is
allowed.

### 10.2 Payments

With the old tarball still in `~/bugnet-payments-release`, the script switches back (it skips
unpacking a version already in `/opt/bugnet/payments/`):

```sh
cd ~/bugnet-payments-release
sudo bash deploy/vps-install.sh bugnet-payments-<old>.tgz
sudo bash deploy/vps-install.sh --start
```

Or by hand, which leaves `/etc/bugnet/payments.release` naming the newer version, so a later
`--start` would start it again:

```sh
sudo systemctl disable --now bugnet-payments@<new>
sudo systemctl enable --now bugnet-payments@<old>
curl -fsS http://127.0.0.1:8447/healthz
curl -fsS http://127.0.0.1:8450/healthz
```

Before rolling back across a Payments migration: Ask bugnet-22.

### 10.3 Gateway

The old version's folder stays in `/opt/bugnet/gateway/<old>`:

```sh
sudo systemctl disable --now bugnet-gateway@<new>
sudo systemctl enable --now bugnet-gateway@<old>
sudo systemctl enable --now bugnet-x402-crawl@<old>.timer
sudo systemctl disable --now bugnet-x402-crawl@<new>.timer
curl -fsS http://127.0.0.1:8787/healthz
```

If the index changed with that release, put the old `index.json` back in the 7.1 order.

### 10.4 Website, pages

- Website: the Roll back section of `internal/deploy/website/README.md` (*workspace*,
  bugnet-7f).
- Session page: copy the previous bundle back with 5.5's lines. bugnet-website keeps each one
  under `packages/session-page/release/`.
- Secret page: where previous builds are kept: Ask bugnet-ea.

## 11. Incidents and lessons (2026-11-09)

### 11.1 `bad_spec`: mixed repo versions

- **What happened.** The first production x402 test, off camera, failed with `bad_spec`. The
  router (with Task 43B) sends the egress spec field `source`, but `ship.sh` had built
  `bugnet-run` from a stale branch in the controller's lane (`d0aabdc`).
- **Fix.** Redeployed at 04:08Z with router `b1ce86f`, edges `5a65a06`, run `944471e`. The
  rerun passed.
- **Lesson.** Build all four sibling repos at the same integration head, and read `ship.sh`'s
  first four lines every time (5.3). `ship.sh` now refuses mixed checkouts (5.1 step 4).

### 11.2 Payments code folder 0700

- **What happened.** `vps-install.sh` at `4ca57b3` runs with `umask 077` for the secrets, so
  `/opt/bugnet/payments/<v>` came out 0700: root-owned and closed to `bugnet-payments`, the user
  the service runs as.
- **Fix.** `03d8ed4`: the script creates the code folders 0755 and runs
  `chmod -R go-w,a+rX` on the version folder.
- **Lesson.** Use `vps-install.sh` from `03d8ed4` or later. A script that sets a strict umask must
  set code folder modes itself.

### 11.3 `._` files in the Payments migrations

- **What happened.** The `4ca57b3` tarball, built on macOS, carried 31 AppleDouble `._` files.
  On Linux they unpack as real files, and the ones under `migrations/` broke the migrations. They
  were removed by hand before the start.
- **Fix.** `2514668`: migrations run only `NNNNN_name.sql` files, and the tarball is built with
  `COPYFILE_DISABLE=1 tar --no-mac-metadata --no-xattrs` (6.1).
- **Lesson.** Always run the `grep -c` check of 6.1; it must print `0`.

### 11.4 Phantom Lighthouse refusals

- **What happened.** On a public site, Phantom adds Lighthouse program assertion instructions
  around the USDC transfer, some naming the fee payer, and Payments refused those payments.
  `bed54a3` accepted them after Payments' own 4 instructions, but the next payment was refused
  (`instructions_length`): Phantom adds them before the transfer too.
- **Fix.** `20454a2` finds the transfer after leading assertions and passed a real Phantom payment
  on the test host. The founder then ruled that only Lighthouse assertions (discriminator 2 or
  more) may name the fee payer, never `MemoryWrite` or `MemoryClose`. `25cbc55` does that and is
  live.
- **Lesson.** Test any change to the payment checks with a real Phantom payment on the test host
  before production. Refused payments log their transaction (`1c48a36`); payment headers are
  redacted, so payloads are never stored.

## 12. Final checklist

Before:

- [ ] No filming freeze (founder).
- [ ] The four `lanes/c1` checkouts on `deploy/prod`, pushed, trees clean
      (`ship.sh --check-heads` prints `ok` four times).
- [ ] Payments tarball: `grep -c` printed `0`.
- [ ] Payments `[router] minutes_claim` matches the router: on only while a release with start
      windows runs.

Router side:

- [ ] `ship.sh` ended with `deploy.sh: deployed <v>`.
- [ ] Every `check.sh` line is `ok`.
- [ ] `curl -sI https://preview.bugnet.sh/` shows `strict-transport-security`.

Payments, gateway, website:

- [ ] `vps-install.sh --start` printed `is up on 8447 and 8450`.
- [ ] Wallets funded: fee payer 0.3 SOL, refund $25 USDC, allowance $0.01 USDC.
- [ ] Index in order: Payments, router, gateway.
- [ ] `/etc/bugnet/gateway.env` is `-rw-------` `root root` and holds the three names.
- [ ] `systemctl is-active bugnet-gateway@<v>` is `active`, and
      `curl -fsS https://mcp.bugnet.sh/healthz` answers.
- [ ] Website deployed by bugnet-7f; `pay.bugnet.sh` and `bugnet.org` answer through it.

Self host, after a `ship-host.sh` run or a router ship that changes `[self]` (section 13):

- [ ] `sudo /opt/bugnet/host/current/bugnet-hostctl status` on the server prints `ok` first, or
      only the lines 13.2 step 4 allows.
- [ ] `sudo /opt/bugnet/host/current/deploy/host/check-host.sh` prints no `fail` line.
- [ ] `/monitor` on the VPS shows no `self` line but those, and a `self` quote reads available.
      A quote reads unavailable while the ship kept an earlier cordon, after a Firecracker
      change until 13.4's build, and while 13.9 keeps `self` closed on the router side, which
      also shows `self is kept out of placements, ...` on `/monitor`.

After:

- [ ] `sudo /opt/bugnet/check.sh x402` passes.
- [ ] No secret value was printed, pasted or committed.
- [ ] `/etc/bugnet/keys/` backed up off the VPS, encrypted, after any key change.

## 13. Self host

Bugnet's own server runs the `self` provider's CPU sandboxes. Each sandbox is a Firecracker
microVM kept by the `bugnet-host` daemon. The server is a OneProvider machine in Paris: a Dell
PowerEdge R210 II, a Xeon E3-1220 (4 threads, AVX but no AVX2), 16 GB of ECC memory and two
spinning disks, `sda` for the system and `sdb` for the sandboxes' thin pool. It runs Ubuntu 22.04
with the HWE kernel 6.8 on `62.210.129.131` (`eno1`, IPv4 only), and `h1.hosts.bugnet.sh` points
at it. The design is `docs/superpowers/specs/2026-12-02-self-host-provider-design.md`
(*workspace*, "spec" below). `deploy/host/README.md` explains the scripts. This section is the
order of operations.

Log in from the Mac. The admin user `bugnet` has sudo with no password, so `sudo -n` works:

```sh
ssh -i ~/.ssh/bugnet_sandbox bugnet@62.210.129.131
```

Every `bugnet-hostctl` line below runs on the server, and every `bugnet-ops` line on the VPS. The
release keeps `bugnet-hostctl` at `/opt/bugnet/host/current/bugnet-hostctl`, and no script puts
it on root's `PATH`, so the lines below give that full path. Placeholders: `<v>` a daemon version
(`ship-host.sh` names it by the UTC minute and the router commit, such as
`20261208-0412-0c5f667`), `<image>` an image version such as `2026.12.1`, `<id>` a VM id (`vm-`
and 20 hex).

| Part | Version |
| --- | --- |
| `bugnet-host`, `bugnet-hostctl` | `20261208-0315-79cbdb5` (shipped 2026-12-08 03:15Z; previous `20261207-2218-e7f2b63`) |
| Firecracker and the jailer | v1.18.0 (`deploy/host/pins.conf`) |
| Guest kernel | `kernel-6.1.193-2` (`deploy/host/pins.conf`) |
| Image and templates | `2026.12.1`, sizes `canary`, `2x2`, `2x4`, `4x8`, `4x12`; 705 MiB of templates in all (rebuilt 2026-12-07 with `noinit_itable`, record `bc4410f`) |

### 13.1 What runs where

| Unit | Runs as | Listens on | Does |
| --- | --- | --- | --- |
| `bugnet-host.service` | root | `62.210.129.131:7443` | The core: `HostService` over mutual TLS for the router, records, admission, lifetimes, the abuse detector, jails, network slots, thin volumes, cgroups. A restart leaves the VMs running (`KillMode=process`) |
| `bugnet-host-relay.socket`, `bugnet-host-relay.service` | `bnrelay`, no capabilities, `MemoryMax=256M` | `62.210.129.131:443` | The gate relay: previews and gate calls from the VPS to each VM's gate on 29417 |
| `bugnet-host-logs.service` | `bnlogs`, `MemoryMax=128M` | none | Drains each VM's Firecracker log and metrics pipes into `/var/lib/bugnet-host/logs/` |
| `bugnet-host-ping.timer` | root, no capabilities | none | Each minute: an ok ping, or a fail ping that carries the problem lines, to the outside heartbeat (13.9) |
| `bugnet-host-window.timer` | root, no capabilities | none | Tuesday 04:00 UTC: the patch window (13.5) |
| `bugnet-host-fcwatch.timer` | root, no capabilities | none | Monday 06:00 UTC and 5 minutes after boot: Firecracker's newest release into `/var/lib/bugnet-host/release/fc-release.json` |
| `run-bugnet\x2dhost-jail.mount` | | | tmpfs `/run/bugnet-host/jail`, `nosuid`, 0711, 12 GiB |
| `nftables.service` | | | The host table `inet bugnet_host`. The core stays cordoned while the table is missing or changed |
| `bugnet-watchdog.service` | | | Loads the board's watchdog driver at boot. `kernel.panic = 10` and `panic_on_oops = 1` reboot a hung or panicked host |
| `chrony`, `smartd`, `unattended-upgrades` | | | Time, disk health into `/var/lib/bugnet-host/smart.log`, daily security updates |

Each VM runs in a slot N, whose build names it `bn<N>-<8 hex>` afresh before the VM exists. The
slot's systemd scope, `bugnet-vm-<slot name>.scope` in `bugnet-vms.slice`, holds the VM's waiter
(root only until it starts the jailer, then uid 202000 + N) and its Firecracker under the jailer
(uid 200000 + N), chrooted in `/run/bugnet-host/jail/<slot name>/firecracker/<slot name>/root`.
The VM's record names that folder in its `jail` field. The VM also has a network namespace
`bn<N>` and a thin volume on `sdb`. Each agent call runs a short helper as uid 201000 + N in
`/sys/fs/cgroup/bugnet-host-helpers`. Image pulls run as `bnimage`. List the scopes with
`systemctl list-units 'bugnet-vm-*'`.

From the internet the server answers TCP 22 (admin SSH, keys only), DHCP and rate-limited ping.
TCP 7443 and 443 answer only `62.72.21.74` and live `dev_sources` entries (13.8). Every VM's
traffic leaves from `62.210.129.131`, each slot with a source port block of its own (13.12).

| Path | Holds |
| --- | --- |
| `/opt/bugnet/host/<v>/` | `bugnet-host`, `bugnet-hostctl`, `firecracker`, `jailer`, `vmlinux`, `SHA256SUMS`, `COMMITS`, and the release's own `deploy/host` and `deploy/vps/config/mining-pools.txt`. `current` links the live version and `previous` the one before, for a rollback |
| `/etc/bugnet-host/host.toml` | Settings, installed from `deploy/host/host.toml` by `ship-host.sh`, never edited by hand |
| `/etc/bugnet-host/host.env` | Secrets only, never printed: `BUGNET_HOST_PING_URL`, `BUGNET_HOST_FAIL_URL`, and `BUGNET_IMAGE_TOKEN` (a token that can only read packages) if the self base is a private package |
| `/etc/bugnet-host/mining-pools.txt`, `/etc/bugnet-host/nftables/` | The mining-pool ranges every slot drops; the host table |
| `/var/lib/bugnet-host/` | 0750 root:bugnet-host. `vms/<id>.json` (one record per VM, 0700), `heartbeat`, `thin.json` (the pool), `templates/<image>/<size>/` (on disk, never a tmpfs), `images/` (the read-only bases, 0711), `logs/<id>` (bnlogs), `keys/` (the API's pair and CA, 0700), `relay/gate.pem` (0750 root:bnrelay), `release/fc-release.json`, `fc-shipped`, `fc-security`, `smart.log` |
| `/run/bugnet-host/sock/` | `ctl.sock` (root, `bugnet-hostctl`), `routes.sock` (the relay), `logs.sock` (the log drain) |
| `/run/bugnet-host/window.json` | The announced patch window, gone after a reboot |

The VPS side: `[self]`, `[[self.sizes]]` and `[images.self]` in `config/router.toml`; the
daemon's CA and the router's client pair in `/etc/bugnet/self-ca.pem`,
`/etc/bugnet/self-client.pem` and `/etc/bugnet/keys/self-client-key.pem`; `SELF_HEARTBEAT_URL`
in `router.env` (the deploy warns without it, and a failure between the router and self then
pages nobody); the relay's public pair in `/var/lib/bugnet-certs/self-h1/`. The router README
"The self provider" explains each.

Read the state of the server at any time:

```sh
sudo /opt/bugnet/host/current/bugnet-hostctl status
```

It prints `ok` first when no problem line stands, then `version <v> boot <id>`, `taking creates`
or `cordoned: <reasons>`, `drain_by <time>` when one is set, `vms <n> of 512`,
`memory used <n> MiB of a budget of <n> MiB, <n> MiB available, cpu some <n>%`, and a
`template <image> <size> ready, <n> MiB non-zero` line per template. With problem lines it prints
each as `problem: <line>` instead of `ok`, and exits 1 (13.9).

### 13.2 Ship and roll back the daemon

`deploy/host/ship-host.sh` ships the daemon, its settings and its pinned binaries. Like `ship.sh`,
production ships run from `lanes/c1/router` on `deploy/prod`.

1. **Before.** As 5.1: no filming freeze, a clean tree, `deploy/prod` pushed. The script refuses
   a router, proto or run checkout with uncommitted changes or untracked files that would ship,
   and a router off `deploy/prod` unless `--allow-branch` is given. On the server, read
   `sudo /opt/bugnet/host/current/bugnet-hostctl status` and note its `cordoned:` reasons, if it
   has any: step 3 needs them. After its restart the ship waits for `ok`, but a problem line the
   old core already had, such as `reboot required` (13.5) or a newer Firecracker release (13.4),
   does not hold it. A line that is new does. Four lines always hold it, even when the old core
   had them, so clear them first:
   `certificate unreadable: ...`, `Firecracker release check unreadable: ...`,
   `fc-shipped unreadable: ...` and `Firecracker v<a> runs, v<b> is shipped` (13.9).
2. **Dry run.** It prints each step, reads the server over SSH as root and changes nothing:

   ```sh
   deploy/host/ship-host.sh --dry-run
   ```

   The steps, in order: check the server (`current`, the core unit, the API's keys, the relay's
   `gate.pem`, the two heartbeat lines of `host.env`, a release name not used yet) and say so
   when the Firecracker version changes; take Firecracker, the jailer and the guest kernel of
   `deploy/host/pins.conf`, each checked against its pin; build `bugnet-host` and
   `bugnet-hostctl` for linux/amd64 with `CGO_ENABLED=0`; copy them all with the committed
   `deploy/host` and mining list over admin SSH to `/opt/bugnet/host/<v>/` and check
   `SHA256SUMS` there; point `current` at it and `previous` at the old one; install `host.toml`,
   the mining list and every unit of `deploy/host/systemd`; read the core's problem lines and
   cordon, cordon it, and wait while a create is in flight (at most the router's
   `ready_timeout`, 60 s); restart the core, the relay and the log drain; cordon the new core at
   once, with the old cordon's reason if it had one; write `fc-shipped`; enable the patch window,
   heartbeat and release check timers; wait up to 180 s for `status` to read `ok`; uncordon,
   unless the old core was cordoned.
3. **Ship.**

   ```sh
   deploy/host/ship-host.sh
   ```

   VMs keep running through the restart. An Exec stream in flight breaks, and the router
   reattaches to the job within about 30 s. The ship writes the shipped Firecracker version to
   `/var/lib/bugnet-host/fc-shipped` after the core's restart. When that version differs from
   the one before, the script says every template goes not ready: follow 13.4's Firecracker
   steps. The ship does not wait on those `template missing` lines. It prints the status it
   waited for and ends with
   `ship-host.sh: /opt/bugnet/host/current names <v>, Firecracker <version>`. A ship's length,
   measured on 2026-12-07: 1 min 51 s to 1 min 57 s, the first ship 3 min 52 s with its status
   wait; a rollback 12 to 13 s.

   If `status` does not read `ok` within 180 s, the script prints the lines that hold it and
   stops, and the core stays cordoned with `ship-host status not ok` in its reason. Fix those
   lines, check `status`, then `sudo /opt/bugnet/host/current/bugnet-hostctl uncordon`, or roll
   back. Two lines ask for a plan rather than a fix, so they cannot clear then:
   `Firecracker v<new> is out, v<old> is shipped` (13.4) and a `SMART warning` that names a disk.
   Read their row in 13.9 and uncordon past them. `status` shows them until the plan is done.

   `uncordon` lifts more than the ship's cordon, so two cases take another step instead:

   - The core was cordoned before the ship (step 1) for a part a restart may forget: an
     operator's reason, `escape suspected`, `disk failed: ...` or a stray VMM's hold
     (`VMM <pid> of <id> runs outside its scope`, or `unread: ...`). The ship kept those parts.
     The script's last line names its reason, `<kept parts>; ship-host status not ok`. An
     `uncordon` now would leave the core taking creates. Once the lines are dealt with, cordon
     again with the kept parts alone, the text before `; ship-host status not ok`, which
     replaces the ship's reason:
     `sudo /opt/bugnet/host/current/bugnet-hostctl cordon --reason '<kept parts>'`. Never type
     back a part the core sets itself, such as `recovery has not finished`: the ship keeps
     none. The core stays cordoned until each cause is dealt with (13.9), and a part whose
     cause is gone is left out. A stray VMM's part is dealt with once a person has ended that
     VMM, whose pid
     `sudo /opt/bugnet/host/current/deploy/host/check-host.sh firecracker-outside-core` names.
   - The `cordoned:` line names `window`: the patch window came due during the ship, and the
     script stops at once. Leave the cordon. The window's reboot clears the window's part,
     while `uncordon` calls the window off (13.5). The ship's own cordon outlives that reboot,
     since the core keeps an operator's cordon in `/var/lib/bugnet-host/cordons.json`. Read
     `status` as soon as the core is back. If it reads `taking creates`, the core took creates
     from its boot unchecked, so cordon it at once:
     `sudo /opt/bugnet/host/current/bugnet-hostctl cordon --reason ship-host`. Then check the
     lines as in step 4, and uncordon, cordon again with the kept parts alone (above), or roll
     back.

   A ship given `--keys` or `--relay` installs them before its status wait. Keep the Mac's copies
   until a run has reached that wait, then delete them, also when the wait stopped: the script's
   reminder to do so prints only after a ship that ends well.
4. **Check.** `status` prints `ok`. Otherwise it lists only lines the old core already had
   (step 1), a cordon the ship kept for an earlier reason, lines step 3 uncordoned past and,
   after a Firecracker change, `template missing` until 13.4's build. The release's own check
   prints no `fail`:

   ```sh
   sudo /opt/bugnet/host/current/deploy/host/check-host.sh
   ```

   On the VPS, `curl -s http://127.0.0.1:8081/monitor` shows no `self` line but `self <line>`
   for those same lines, and `self is kept out of placements, ...` while 13.9 keeps `self`
   closed on the router side.

Roll back to the previous version the same way, with a cordon, a wait, the restart and the
status check. It builds and copies nothing: it checks the previous release's sums, swaps
`current` and `previous`, and installs that release's settings and units. A unit only the newer
release had stays installed:

```sh
deploy/host/ship-host.sh --rollback
```

A rollback across a Firecracker change makes every template built on the newer Firecracker read
not ready, since a snapshot loads only on the Firecracker that took it. `self` then sells again
once the router names an image version with templates of the Firecracker that runs: the previous
image version, if it is not retired yet, or a new build (13.4). So retire the older image version
only after a new Firecracker has served a day. A rollback to an older Firecracker meets
`Firecracker v<new> is out, v<old> is shipped`, with `<old>` the version it rolled back to, as a
new line, whether or not the newer one was the newest release. That line holds the status wait:
handle it as step 3 says.

Settings: a change to `deploy/host/host.toml` is a commit and a ship, never an edit on the
server. The `host.env` lines also go through the ship: `--env FILE` names a private file on the
Mac with `NAME=value` lines, which replace those names' lines in `/etc/bugnet-host/host.env` and
keep the others. It takes `BUGNET_HOST_PING_URL`, `BUGNET_HOST_FAIL_URL` and
`BUGNET_IMAGE_TOKEN` alone. The script never prints a value. Router-side changes ship with
`ship.sh` (section 5).

A ship keeps an operator's or an escape's cordon: the new core is cordoned again with the old
reason and stays cordoned after the ship. After a stopped status wait, step 3 says how to keep
it. That cordon outlives a restart of the core by hand and a reboot: the core keeps an
operator's reason and a suspected escape in `/var/lib/bugnet-host/cordons.json` on the state
disk, takes them back as it starts, and only `uncordon` clears them. A file there that does not
read cordons the core with `the saved cordons do not read: ...`. After either, still read
`status`, and if the old reason is gone from its `cordoned:` line, cordon again with it at once.
An escape also keeps `self` closed on the router side (13.9), so no reboot reopens its sales.
An operator `drain-by` is dropped by a ship and a restart alike, so set it again afterwards if
it must hold.

### 13.3 Router rollbacks while `self` has sandboxes

These are the two rules of 10.1, with their steps.

**Rule 1: never drop `self` while it has live placements** (from stage 1). The deploy guard
refuses such a deploy and names `self`. To roll back to a bundle without `self` anyway:

1. Keep `self` out of new starts with the image lever, the stage 1 rollback of spec section 10:
   in `config/router.toml` set `[images] accept = ["2026.11.3"]` and
   `exempt = ["local", "lium", "boat", "boxd"]`, commit and ship (5.3). Boat and boxd have no
   image version, and `ImageAccepted` refuses an empty one, hence the `exempt` line.
2. Wait until no placement is live on `self`. Paid time runs up to 24 hours 7 minutes:

   ```sh
   sudo bugnet-ops image use --provider self   # live_placements=0 on each line
   ```

3. Ship the older bundle (10.1).

The lever works in stages 1 and 2 alone. From stage 3 no other CPU provider is configured, so
keeping `self` out of new starts stops every CPU start: fix forward instead, which is usually
quicker at any stage.

**Rule 2: from stage 5, never below the stage 3 bundle.** Stage 5 runs
`sudo ./deploy.sh drop-keys` once the founder has cancelled the three accounts. It is an explicit
command that no deploy runs. Older bundles list boat, e2b and boxd, whose keys are then gone.
Before stage 5, the stage 3 rollback ships the stage 2 settings again and needs those keys.

### 13.4 Templates and image versions

A create is a restore from the snapshot template of its size and image version. Templates live in
`/var/lib/bugnet-host/templates/<image>/<size>/`, one per size. A template is built once and never
rebuilt in place: while any VM of its version lives it maps the template's memory, and a snapshot
loads only on the Firecracker that took it. So every rebuild is a new image version. Templates
are rebuilt at least once a month, and after every change to the guest kernel, Firecracker,
`bugnet-run` or the agent (spec 7.6). A new `bugnet-run` alone works without one, but each create
then uploads the runner over the VPS link (about 10 MB), so rebuild soon after a runner release.

**A new image version.** On the Mac, in `router`:

1. Build the image as `deploy/image/README.md` "Build, check and roll out" says, with a new
   `deploy/image/VERSION`, on the `prod` channel. CI's `self-base` job makes the self base disk
   and pushes the record with its `self` section to a branch
   `image-records/prod-<image>-self-<run id>`. Bring that record into
   `deploy/image/builds/prod-<image>.json`.
2. Pull the base and build the five templates on the server, one size after another:

   ```sh
   scripts/image.sh build self --channel prod --version <image>
   ```

   It runs `bugnet-hostctl image pull` and `bugnet-hostctl template build --version <image>` over
   admin SSH (`BUGNET_SELF_SSH` holds the ssh arguments), then adds each size's bytes to the
   record. A size already built prints `<image> <size> is built already`. A builder holds
   `min(size, 1024 MiB)` plus the VM overhead plus 1 GiB of the start line while it runs (2,136
   MiB for `4x12`), so build when the server has that room. The 4x12 build took 2 minutes 43
   seconds on a test image; all five on the real image took 6 min 6 s
   (7 min 2 s with the pull) on 2026-12-07, and 6 min 40 s at the rebuild that day.
3. Check that no two clones share random bytes, ids or host keys:

   ```sh
   scripts/image.sh check self --channel prod --version <image>
   ```

   It clones each template twice under the lab identity, which needs an uncordoned server and
   the lab's 2 VMs free (13.11). Each size prints `check <image> <size>: ok`.
4. Run the image rows: `scripts/live-test.sh --suite image self`, IMG1 to IMG10 (spec 4.4), with a
   dev entry for the Mac (13.8).
5. In `config/router.toml` set `[images.self] version = "<image>"`, and copy `os` and
   `[images.self.tools]` from the record's `self` section (`TestSelfImageTools` fails until they
   match). While `[images] accept` is set (stages 1 and 2), put `<image>` at its front too, or
   `self` is kept out of every start. From stage 3 `accept` is empty and `exempt` is
   `["local"]`: leave both so, since a version added to an empty `accept` keeps every other
   provider's image version out. Commit the settings and the record, and ship (5.3).
6. VMs of the old version keep mapping its templates until they end, up to 24 hours 7 minutes.
   Until it is retired, its templates' bytes also come off the sandbox budget (13.10). Retire
   it once its VMs have ended. The command refuses while a VM of the version lives:

   ```sh
   scripts/image.sh retire self --version <old image>
   ```

   Then take the old version off `[images] accept`, if listed.

**A Firecracker upgrade** (ruling R65). The server takes only templates of the Firecracker it
runs, so every template goes not ready at the core's restart, and `self` sells nothing until the
new version's templates are built and the router names them. Keep that gap to minutes:

1. Put the new release in `deploy/host/pins.conf` (`FC_VERSION`, `FC_URL`, `FC_TGZ_SHA256`,
   `FIRECRACKER_SHA256`, `JAILER_SHA256`), run the host module's live tests on the server
   (`host/scripts/host-test.sh`, router README "The self daemon"), commit.
2. Build the next image version's OCI image and self base first (step 1 above). CI needs no
   server and does not depend on Firecracker.
3. Ship the daemon (13.2). The ship prints that every template goes not ready. Live VMs keep the
   copy of the old binary their jailer made, and run out their time.
4. At once, steps 2 and 3 above for the new version, then step 5's settings ship. `self` sells
   again. The gap is not measured yet (the timed run
   was skipped on 2026-12-07). Its parts measured: the five templates about 6 to 7 minutes, a ship
   about 2 minutes.
5. If the release fixes a security bug, mark it, after the ship and never before. The core then
   counts every VM still on an older Firecracker as a pending fix, and the next patch window
   (13.5) ends those VMs:

   ```sh
   sudo /opt/bugnet/host/current/bugnet-hostctl fc-security <version>   # such as 1.18.1
   ```

   For a VM escape, end them at once with `window now` (13.5).
6. Retire the old image version once its last VM has ended (step 6 above).

### 13.5 The patch window and an urgent reboot

Kernel updates need a reboot, which ends every VM (Firecracker has no live migration). Timers run
the window with no person needed (spec 8.5, decision 12.6 c):

1. A fix is pending when `/run/reboot-required` exists (unattended-upgrades writes it), or when a
   Firecracker marked with `fc-security` is newer than one a live VM runs. With nothing pending,
   the Tuesday timer prints `nothing is pending, the window is skipped`.
2. With a fix pending, the core announces `drain_by` at the next window, Tuesday 04:00 UTC.
   `status` shows it as `drain_by <time>`. From 24 hours 7 minutes before it, a quote whose paid
   time would cross it shows `self` unavailable, every extension stops at it, and the core
   refuses a create that would outlive it. So in a week with a fix the windows on sale shrink
   through Monday.
3. At 04:00 UTC `bugnet-host-window.service` runs `bugnet-hostctl window run`. The core cordons
   with the reason `window`. The router's `self_window` job, which runs each minute, sees that
   reason and ends each ready `self` placement as an `operator` end that refunds its unused time.
   One run ends them all, 8 at the same time, within its 150 s; what it cannot end, the next run
   ends. The core waits up to 10 minutes for production VMs to end, then reboots.
4. After the boot, recovery ends any VM still recorded as `host_reboot`, an outage refund. The
   templates load and admission opens. The window's cordon and `drain_by` are gone, since the
   window's state lives on a tmpfs. For another cordon that stood at the window, see the first
   bullet below. A window pages through its own lines in any case: the pending fix's line
   (`reboot required`, or the security fix line of 13.9) holds the outside heartbeat failed from
   then on, and the window's cordon is a new problem line at 04:00 UTC. The reboot also stops
   both heartbeats (13.9) until the core reads well again. Whether those missed pings page on
   top depends on the outside check's grace, which is set on the outside check itself and not
   recorded here. A reboot took 195 s from `reboot` to SSH on 2026-12-07, so a grace under about
   4 minutes pages on each window's reboot.

Check a window afterwards:

```sh
journalctl -u bugnet-host-window -o cat -n 20
sudo /opt/bugnet/host/current/bugnet-hostctl status
```

- If another cordon stands at the window (an operator's, an escape, the host table), the reason
  reads `<reason>; window`. The router's job then ends nothing, and the reboot ends those
  sandboxes as `host_reboot`, an outage refund. Lift an operator cordon before Tuesday 04:00 UTC
  unless that is meant. An operator's or an escape's cordon stands again after the boot, kept in
  `/var/lib/bugnet-host/cordons.json` until `uncordon`. Even so, when an escape is suspected,
  close `self` on the router side at once, as 13.9 "A suspected escape" says: in
  `config/router.toml` set `[images] accept = ["2026.11.3"]` and
  `exempt = ["local", "lium", "boat", "boxd"]`, commit and ship (5.3), and keep it so until the
  cause is known. No reboot, the Tuesday 04:00 UTC window's or any other, can then reopen `self`
  sales. For an operator's cordon that must hold, read `status` after the boot and cordon again
  if its reason is gone.
- A failed reboot is not tried again on its own. The window's cordon stays and pages. Reboot by
  hand once the cause is fixed: `sudo systemctl reboot`.
- When the core was down at 04:00 UTC, or the timer did not run, the core's sweep starts the
  missed window from one minute past its time, as soon as the core runs. A window missed while
  the whole server was down never runs at boot (the timer has no `Persistent` line): that boot
  already ended every VM, as the window would have.
- `uncordon` calls off a window that waits, and clears a `drain_by` that has
  passed. It also lifts the operator's, an escape's and a healed disk's cordons, so use it
  knowingly.

**An urgent reboot**, for a security fix that lets a guest escape its VM. It runs step 3 at once,
pending or not, and live sandboxes end with refunds of their unused time:

```sh
sudo /opt/bugnet/host/current/bugnet-hostctl window now
```

It prints `cordoned for the window, waiting up to 10m0s for production VMs`, then
`no production VM is live` or how many the reboot ends, then `rebooting`.

**Planned work with notice**, such as a disk swap: set an operator `drain_by` so nothing is sold
past it, then cordon at the time. A `drain_by` in the past is ignored, and a ship clears it
(13.2):

```sh
sudo /opt/bugnet/host/current/bugnet-hostctl drain-by 2026-12-15T09:00:00Z
sudo /opt/bugnet/host/current/bugnet-hostctl drain-by clear
```

### 13.6 Rebuild from scratch

The server holds no money state and nothing a user keeps, so it has no backup. A dead disk
(`disk_failed`, there is no RAID), a reinstall or a new server is rebuilt from git, the image
record, the CA on the Mac and the `host.env` lines. Every VM is lost; the router reads each one
gone and refunds it as Bugnet's own outage.

1. **Founder.** Reinstall Ubuntu 22.04 from OneProvider's panel, with the admin user `bugnet`,
   the Mac's key `~/.ssh/bugnet_sandbox.pub` and passwordless sudo. A replaced disk takes the
   reinstall too, even `sdb` alone: the system on `sda` keeps the dead pool's
   `/var/lib/bugnet-host/thin.json`, templates and records and an enabled core, so
   `setup-host.sh --pool` skips the new disk and step 6's `--first` refuses. The reinstall gives
   the server a new host key: on the Mac, drop the old one with `ssh-keygen -R 62.210.129.131`
   before step 2. A new address also needs a new `h1.hosts.bugnet.sh` A record and a code change
   at every place the router names `62.210.129.131`. `git grep -n 62.210.129.131` in `router`
   lists them: the daemon's `host.toml`, host table and units, `host/internal/netslot/rules.go`,
   the default SSH destinations of `ship-host.sh`, `image.sh` and `host-test.sh`, `[self] addr`
   in `config/router.toml`, and their tests.
2. **Copy the setup scripts** from the Mac, in `lanes/c1/router`. `COPYFILE_DISABLE=1` and the two
   flags keep macOS's `._` files out (11.3):

   ```sh
   COPYFILE_DISABLE=1 tar --no-mac-metadata --no-xattrs -cf - deploy/host \
       deploy/vps/config/mining-pools.txt |
       ssh -i ~/.ssh/bugnet_sandbox bugnet@62.210.129.131 \
       'mkdir -p self-setup/router && tar -C self-setup/router -xf -'
   ```

3. **Set up the host**, on the server:

   ```sh
   cd ~/self-setup/router/deploy/host && sudo ./setup-host.sh
   ```

   When it changes the host's rules it arms `bugnet-host-nft-revert.timer`, which puts the old
   rules back after 5 minutes (ruling R4), and says so. Within those 5 minutes prove a fresh login
   from a second terminal on the Mac, then stop the timer:

   ```sh
   ssh -i ~/.ssh/bugnet_sandbox bugnet@62.210.129.131 'echo fresh-login-ok'
   sudo systemctl stop bugnet-host-nft-revert.timer
   ```

   When it prints `reboot then, linux-generic-hwe-22.04 is installed`, reboot
   (`sudo systemctl reboot`), log in again and run `sudo ./setup-host.sh` once more. Then
   `sudo ./check-host.sh` prints `ok` or `skip` for every item: the pool, the daemon's units and
   folders and the blackhole route read `skip` until the first ship. `--lab` is never used on a
   production server. Install `jq` too, which 13.11 to 13.13 use: `sudo apt-get install -y jq`.
4. **New certificates**, on the Mac (13.7). The server's old key is gone with it:

   ```sh
   go run ./cmd/bugnet-dev mtls init --host --renew --out ~/bugnet-host-mtls-<date>
   ```

   Put the printed `cert_sha256.self-client=` and `cert_sha256.dev-client=` values into the
   identities' `cert_sha256` in `deploy/host/host.toml`, and commit. A ship refuses a
   `host.toml` with a TCP identity and no pin, whose core would serve no TCP.
5. **The relay's pair and the `host.env` lines**, on the Mac, each in a private folder. The
   relay's pair is the one `bugnet-certs` keeps on the VPS. Its key passes only through the pipe:

   ```sh
   install -d -m 0700 ~/bugnet-host-<date> ~/bugnet-host-<date>/relay
   ssh -p 2222 <admin>@62.72.21.74 \
       'sudo tar -C /var/lib/bugnet-certs/self-h1 -cf - fullchain.pem key.pem' |
       tar -C ~/bugnet-host-<date>/relay -xf -
   ```

   Write `~/bugnet-host-<date>/host.env`, one `NAME=value` a line: `BUGNET_HOST_PING_URL` and
   `BUGNET_HOST_FAIL_URL` from the outside heartbeat check (both needed), and
   `BUGNET_IMAGE_TOKEN` only while the self base is a private package.
6. **First ship**, from the Mac, in `lanes/c1/router` on `deploy/prod` with step 4's pins:

   ```sh
   deploy/host/ship-host.sh --dry-run --first --keys ~/bugnet-host-mtls-<date>/server \
       --env ~/bugnet-host-<date>/host.env --relay ~/bugnet-host-<date>/relay
   deploy/host/ship-host.sh --first --keys ~/bugnet-host-mtls-<date>/server \
       --env ~/bugnet-host-<date>/host.env --relay ~/bugnet-host-<date>/relay
   ```

   It refuses before any change without the server pair, the relay's pair or the two heartbeat
   lines. It copies the release, installs the API's pair, `host.env` and the units, and makes
   the thin pool with the release's `setup-host.sh --pool`. That step lays two GPT partitions on
   `sdb`, `bugnet-thin-meta` (1 GiB) and `bugnet-thin-data`, and refuses a disk that holds swap,
   an LVM or RAID volume, or a mount with files in it. It then starts the units and timers,
   reads Firecracker's newest release once, writes `fc-shipped`, gives the core the relay's pair
   with `certs put`, and waits up to 180 s for `status` to read `ok`. On a first ship every
   problem line holds it. If one stands, such as `reboot required` or `clock unsynced`, the core
   stays cordoned `ship-host status not ok`: fix the line, check `status`, then
   `sudo /opt/bugnet/host/current/bugnet-hostctl uncordon`. While the pin lags Firecracker's
   newest release, every first ship meets `Firecracker v<new> is out, v<old> is shipped`.
   Uncordon past it, and past a `SMART warning` that names a disk, as 13.2 step 3 says. A
   `--first` that stopped before the core started runs again under a new version name. Once the
   core has started, `--first` refuses, and later ships are plain ones.

   Once a run has reached its status wait, passed or stopped, delete the Mac's copies of
   `host-server-key.pem` and the relay's `key.pem` (13.2 step 3).
7. **Templates**, for the version `[images.self] version` names (13.4):

   ```sh
   scripts/image.sh build self --channel prod --version <image>
   scripts/image.sh check self --channel prod --version <image>
   ```

   The build writes each size's bytes into `deploy/image/builds/prod-<image>.json`. Commit and
   push that change, as 13.4 step 5 does, or the next ship refuses the checkout.
8. **The router's pair.** Install the `vps/` folder of step 4 with `deploy.sh mtls-host` and deploy
   the current version again (13.7 steps 3 and 5). The router reaches the server from then on.
   Doing it after step 7 keeps the core from raising `template missing` for the router's version.
9. **Check.** `sudo /opt/bugnet/host/current/bugnet-hostctl status` prints `ok`, or only lines
   step 6 uncordoned past. `sudo /opt/bugnet/host/current/deploy/host/check-host.sh` prints no
   `fail`, `/monitor` shows no `self` line but those, and a `self` quote reads available. A
   rebuild from scratch is not timed yet (skipped on 2026-12-07). Its parts measured: reboot to
   SSH 195 s, the first ship 3 min 52 s, the image pull and five templates 7 min 2 s.

### 13.7 Certificates: push and rotation by pin

**The relay's public certificate.** `bugnet-certs` on the VPS keeps `h1.hosts.bugnet.sh` from
Let's Encrypt by DNS-01, as a `remote` name in `names.toml` (cert `self-h1`), in
`/var/lib/bugnet-certs/self-h1/`. The server never holds the DNS token. `router-worker`'s
`self_cert_push` job sends `fullchain.pem` and `key.pem` to the daemon at its start and every 24
hours. The core writes them as `/var/lib/bugnet-host/relay/gate.pem`, and the relay reloads it.

- Read the dates on the server. It prints a line for `api`, `client-ca` and `relay`, each
  `until <time>`:

  ```sh
  sudo /opt/bugnet/host/current/bugnet-hostctl certs
  ```

- Push now: `sudo systemctl restart router-worker` on the VPS. The job runs at the start.
- Read what the relay serves, from the VPS, since 443 admits only it:

  ```sh
  echo | openssl s_client -connect 62.210.129.131:443 -servername h1.hosts.bugnet.sh \
      2>/dev/null | openssl x509 -noout -enddate
  ```

- By hand, when the router cannot push. A first ship takes the pair with `--relay` instead
  (13.6), and any ship can. From the Mac, the key passes only through a pipe:

  ```sh
  ssh -p 2222 <admin>@62.72.21.74 \
      'sudo tar -C /var/lib/bugnet-certs/self-h1 -cf - fullchain.pem key.pem' |
      ssh -i ~/.ssh/bugnet_sandbox bugnet@62.210.129.131 'sudo install -d -m 0700 \
      /root/relay-pair && sudo tar --no-same-owner -C /root/relay-pair -xf -'
  ```

  Then on the server. `certs put` reads only regular files that root owns:

  ```sh
  sudo /opt/bugnet/host/current/bugnet-hostctl certs put /root/relay-pair/fullchain.pem \
      /root/relay-pair/key.pem
  sudo rm -rf /root/relay-pair
  ```

**The API's mutual TLS.** `bugnet-dev mtls init --host` makes a CA of its own, kept on the Mac,
and three one-year pairs: `host-server` for the daemon, `self-client` for the production router
and `dev-client` for live tests (router README "mTLS for the self daemon"). Nothing can revoke a
certificate the CA signed, so `host.toml` pins each client's certificate by its SHA-256, and the
daemon trusts no other. All three pairs of one run end on the same day, so the `api` line stands
for the other two. From 30 days before, `status` shows `certificate api expires <time>` and the
heartbeat pages.

Renew a month before the end, or rotate at once when a key may have leaked. Each step breaks the
old pair, so `self` sells nothing between steps 4 and 5. Do them back to back:

1. On the Mac, in `router`. It prints each path, the `cert_sha256.<name>=` pins, `not_after=`, and
   `delete_once_copied=` for the keys that leave the Mac:

   ```sh
   go run ./cmd/bugnet-dev mtls init --host --renew --out ~/bugnet-host-mtls-<date>
   ```

2. Put the new `self-client` and `dev-client` pins into `deploy/host/host.toml`, and commit.
3. Copy the `vps/` folder to a new folder on the VPS. Never reuse the first install's
   `self-mtls`: `scp -r` into a folder that exists puts the files one level down, where step 5
   does not find them.

   ```sh
   scp -P 2222 -r ~/bugnet-host-mtls-<date>/vps <admin>@62.72.21.74:self-mtls-<date>
   ```

4. Ship the daemon with the new pins and the `server/` folder (13.2), then delete the Mac's
   `host-server-key.pem` once the run has reached its status wait (13.2 step 3). The old
   `self-client` stops working now: quotes show `self` unavailable, and `/monitor` shows
   `self host not reached for <n> s`.

   ```sh
   deploy/host/ship-host.sh --keys ~/bugnet-host-mtls-<date>/server
   ```

5. On the VPS, install the router's new pair and deploy the current version again, since
   `router-api` and `router-worker` read it at their start (deploy README "First deploy"):

   ```sh
   sudo ~/bugnet-deploy/<current>/deploy.sh mtls-host ~/self-mtls-<date>
   cd ~/bugnet-deploy/<current> && sudo ./deploy.sh <current> ./bin
   ```

6. Check, at least a minute after step 5, since `router-worker` names a daemon it cannot reach
   only 60 s after its start: `/monitor` has no `self host not reached` or `self certificate`
   line, and `certs` on the server shows the new `api` date. Delete every file a
   `delete_once_copied=` line named. On the VPS, `rm -r ~/self-mtls-<date>`, whose key
   `mtls-host` deleted already. The `dev/` folder stays on the Mac for the live tests.

### 13.8 Dev source entries

Live tests call the daemon from the Mac as `dev-client`, deployment `dev`, at most 2 VMs. The host
table admits 7443 and 443 only from the VPS and from `dev_sources` entries, each with its own
end. Open one for the Mac's public IPv4 address, for 1 minute to 24 hours:

```sh
sudo /opt/bugnet/host/current/bugnet-hostctl allow <the Mac's IPv4> --for 2h
```

It prints `dev_sources <address> until <time>`.

- While an entry lives, `status` shows `problem: dev_sources entries live: <n>` and the heartbeat
  pages. That page is the record that a dev door is open. Give an entry the shortest time that
  works: there is no command to end one early.
- A ship or a core restart forgets the entries the core knew, while the host table keeps them
  until their end. Run `allow` again after one.
- The dev pair stays on the Mac (`dev/` of `mtls init --host`). `dev-up.sh`, `live-test.sh` and
  `bugnet-dev` read its key through `CREDENTIALS_DIRECTORY`.
- Rows that need more than 2 dev VMs (SELF7, SELF13, SELF16, SELF22, SELF24) raise the
  `dev-client` identity's `max_vms` in `deploy/host/host.toml` with a ship, only while no
  production VM is live, and lower it again after.

### 13.9 Problem lines, pages and `/monitor`

The core keeps a list of problem lines. Three places show them:

- `status` on the server, each as `problem: <line>`.
- The outside heartbeat. Each minute `bugnet-host-ping.timer` sends an ok ping when no line
  stands, else a fail ping that carries the lines (escaped, at most 10 KiB a ping). A new line
  gets an ok ping just before its fail ping, so the change pages. A ping missed for longer than
  the outside check's grace pages too, so a dead server pages. The grace is set on the outside
  check itself and not recorded here; a reboot took 195 s to SSH on 2026-12-07, so a grace under
  about 4 minutes pages on each window's reboot.
  `router-worker` sends its own ping to `SELF_HEARTBEAT_URL` after each good reading of the
  daemon, so a daemon that is down, cordoned for anything but its window, or more than 2 s out of
  step with the VPS clock stops that ping and pages. At the cut (2026-12-08) `router.env` had no
  `SELF_HEARTBEAT_URL`: `deploy.sh` warns by name and `router-worker` logs that it is empty, so
  this ping is not sent until the line is added (it is read at the next `router-worker` start).
- `/monitor` on the VPS (`curl -s http://127.0.0.1:8081/monitor`) shows each line as
  `self <line>`, plus the router's own: `self clock skew <d>`, `self clock unsure` and
  `self host not reached for <n> s`. While any of the three shows, `self` quotes read
  unavailable.

| Line | Means | Do |
| --- | --- | --- |
| `cordoned: <reasons>` | No create is taken. Reasons: an operator's text (`operator` when none was given), `window`, `recovery has not finished`, `host table missing or changed: ...`, `disk failed: ...`, `the thin pool is full`, `escape suspected`, `the Firecracker version is unread, ...`, or a recovery hold's error | Read the reason; the other lines name the cause. `uncordon` lifts only the operator's, the window's, an escape's and a healed disk's |
| `escape suspected: VM <id>: <cause>` | A VM's socket peer was not its own Firecracker. The core ended that VM as `vmm_crash` and cordoned | Treat as an incident. Tell the founder, keep the cordon, close `self` on the router side at once ("A suspected escape" below), read the VM's record and `logs/<id>`, and uncordon and reopen only once the cause is known |
| `host table missing or changed` (in the cordon) | `inet bugnet_host` does not read back by its hash | `sudo /opt/bugnet/host/current/deploy/host/check-host.sh host-table nftables`. Rules change only through `setup-host.sh` (ruling R4) |
| `disk error: ...`, `disk failed` (in the cordon) | The thin pool reads failed or read-only, or the kernel logged an I/O error on a pool disk. Every VM ended `disk_failed`, an outage refund | `sudo smartctl -a /dev/sdb`, then a disk swap, which takes a reinstall and a rebuild (13.6) |
| `thin pool over 80%: data <n>%, metadata <n>%` | The sandboxes' disk fills. At 100% the core cordons | Retire old image versions (13.4). Many large live VMs are the other cause |
| `SMART warning: <time> <disk> <type> <message>`, `SMART warning: <error>` | `smartd` saw a disk warning, kept in `/var/lib/bugnet-host/smart.log` until that file is emptied. A line that names no disk is an error reading that file | Plan a disk swap with OneProvider before it fails. A swap is a rebuild (13.6). A warning judged harmless clears with `sudo truncate -s 0 /var/lib/bugnet-host/smart.log`. A line that names no disk asks no plan: fix what its error names, or empty the file the same way |
| `reboot required` | An update waits for the Tuesday window | Nothing; the window reboots (13.5). For a VM escape fix, `window now` |
| `clock unsynced` | chrony is not in sync. The router stops `self` starts past 2 s of skew | `chronyc tracking`, `systemctl status chrony` |
| `memory under the floor: <n> MiB free, floor 2048 MiB` | Free memory, less the templates' cache, is under the host floor | Look at `status`. Reclaim starts under 1,024 MiB (13.10) |
| `VM <id> ended memory_reclaim in the last hour`, `... host_oom ...` | The core, or the kernel, ended a VM for memory. Full refund, no strike | 13.10; count them in the weekly look |
| `starts held for CPU pressure since <time>` | New starts have waited on CPU pressure (over 40% for 30 s, until under 25%) for more than 10 minutes | Nothing at once; the weekly look counts it |
| `VM <id> cut by the detector: <reason>` | The abuse detector cut a VM's network and ended it (`abuse_scan`, `abuse_flood`, `abuse_mining`, `abuse_spoof`). The router struck its payers | Look it up as 13.12 does, in case a complaint follows |
| `template missing: <image> <size>` | The version the router asks for has no ready template of that size | Build it (13.4). After a Firecracker ship, every size reads missing until then |
| `certificate api expires <time>`, `certificate relay expires <time>`, `certificate unreadable: ...` | A pair ends within 30 days, or a file does not read. While one file does not read, no expiry line shows for the others | 13.7 |
| `Firecracker v<new> is out, v<old> is shipped` | The weekly release check saw a newer Firecracker | Read its release notes. A security fix: 13.4's Firecracker steps |
| `Firecracker v<a> runs, v<b> is shipped` | The core runs an older binary than the shipped one | Ship again (13.2) |
| `Firecracker v<v> is a security fix, VMs live on an older one: <n>` | A `fc-security` mark holds a window pending | Nothing; the window ends them (13.5) |
| `Firecracker release check unreadable: ...`, `... last ran <time>` | `bugnet-host-fcwatch` failed or has not run for 15 days | `journalctl -u bugnet-host-fcwatch`, then `sudo systemctl start bugnet-host-fcwatch.service` |
| `fc-shipped unreadable: ...`, `fc-security unreadable: ...` | A window file does not read | Ship again; `fc-security` writes its file anew |
| `dev_sources entries live: <n>` | A dev door is open (13.8) | Expected while live tests run |
| `no reading of the host: ...` | The core cannot read memory or CPU. Admission refuses every create | Read the error; restart the core only cordoned (13.11) |
| `core <what>: <error>` | A failure in the core's own work, such as `core recovery <id> end`, `core recovery orphan <kind> <name>`, `core window` or `core volume <n>` | Read the error. Each clears itself once the work succeeds; one that stands needs a person |

**A suspected escape.** The core ended that VM and cordoned. That cordon outlives a restart
and a reboot (`/var/lib/bugnet-host/cordons.json`, cleared only by `uncordon`), but one
`uncordon` or a lost state disk reopens sales. So close `self` on the router side too, at once,
and keep it closed until the cause is known:

1. In `lanes/c1/router` on `deploy/prod`, set the `[images]` lines of `config/router.toml` to
   13.3's lever, which accepts no version of `self`'s. At the cut they read
   `accept = ["<image>"]` and `exempt = ["local", "lium"]`:

   ```toml
   [images]
   accept = ["2026.11.3"]
   exempt = ["local", "lium", "boat", "boxd"]
   ```

   In stages 1 and 2, boat, e2b and boxd then take the CPU starts. From stage 3 they are not
   listed, so every CPU start stops while `self` is closed. GPU starts go on.
2. Commit, push and ship (5.1, 5.3).
3. Check on the VPS. `curl -s http://127.0.0.1:8081/monitor` shows
   `self is kept out of placements, its image version "<image>" is not in images.accept`, and
   a `self` quote reads unavailable.

No reboot of the server, the Tuesday 04:00 UTC window's or any other, can then reopen `self`
sales, whatever the core's cordon does. The sandboxes still live run out their time, or a reboot
ends them as `host_reboot`. Once the founder agrees the cause is known and dealt with, put the
two lines back as they were, ship, and uncordon the core.

### 13.10 Admission and memory reclaim

The daemon sells memory on what sandboxes really use (decision 12.2 c), so admission, not a count,
decides whether a start fits. Its settings are `[admission]` in `deploy/host/host.toml`:

| Key | Value | Means |
| --- | --- | --- |
| `memory` | `touched` | Memory counted as sandboxes use it |
| `share_template` | `true` | VMs of a size share the template's untouched pages, copy on write (12.2 c). `false` gives each VM a private copy (12.2 b) |
| `host_floor_mib` | 2048 | Kept back for the host |
| `template_budget_mib` | 1280 | The most of the templates' page cache that the cache cgroup keeps (`memory.min`) and that free memory leaves out |
| `start_line_percent` | 85 | New starts stop once real use plus the new VM's charge passes 85% of the budget |
| `start_charge_mib` | 64 | A new VM's charge until its first reading |
| `overhead_base_mib`, `overhead_divisor` | 40, 256 | A VM's `memory.max` is its size plus 40 MiB plus 1 MiB per 256 MiB |
| `reclaim_below_mib` | 1024 | Free memory under this starts a reclaim |
| `cpu_busy_percent`, `cpu_hold`, `cpu_clear_percent` | 40, 30s, 25 | CPU pressure over 40% for 30 s holds new starts; under 25% they resume. A create already sent goes ahead |
| `idle_after`, `idle_tick`, `idle_tick_run`, `balloon_wait` | 60s, 30s, 2s, 3s | A VM with no call, request or packet for 60 s is paused after its balloon takes back free memory; it runs 2 s every 30 s and wakes on any call, request or packet |
| `max_vms` | 512 | The count cap of slots, uids and source port blocks |
| `origin_cache_mib` | 2048 | Base image cache the host keeps while memory allows |

The sandbox budget is the server's memory, 15,963 MiB, less `host_floor_mib`, less the bytes of
every template on disk, every image version not yet retired included. With 1,280 MiB of
templates it is 12,635 MiB, and the start line 10,739 MiB. An image version kept past its use
shrinks both, so retire it (13.4). A VM's real use is its cgroup's memory less its clean page
cache, plus pages still being written. Free memory, for the floor and the reclaim, is
`MemAvailable` less the templates' cache, at most `template_budget_mib`.
Creates, `dev` and `lab` VMs, canaries and template builders all come from the same budget.

**What a reclaim means.** When free memory falls under 1,024 MiB, the core ends one VM every 2 s,
`lab` VMs first, then `dev`, then the newest production VM, until free memory is back at the
2,048 MiB floor. Each ends as `memory_reclaim`. The router refunds every order of that placement
in full, outside the daily cap, with no strike. If the kernel's OOM killer takes a VM first, it
ends as `host_oom`, refunded the same way. Each one raises a line for an hour, which pages.

- One reclaim after a burst is the design working.
- Reclaims on most days mean the start line is too high. Lower `start_line_percent` (such as to
  80), commit and ship (13.2).
- Never lower `max_vms` or drop a size from `host.toml` while VMs live. The restarted core cannot
  take those VMs back and ends them. A new `max_vms` also moves every slot's source port block,
  so `whois` answers wrongly for any time before the change (13.12).

### 13.11 The lab boundary

The server is production and lab both (founder decision 3, 2026-12-01). Since stage 1:

- No VM runs outside `bugnet-host`. Lab work runs as daemon VMs under the `lab` identity, over
  the root socket, in the same jail, network slot and cgroup as paid VMs. At most 2 lab VMs and
  4,096 MiB (`[lab] max_memory_mib`); admission counts them and a reclaim ends them first. A lab
  VM lives 1 hour. Lab creates need an uncordoned server, and `template check` shares the 2 VMs:

  ```sh
  sudo /opt/bugnet/host/current/bugnet-hostctl lab create --size 2x2
  sudo /opt/bugnet/host/current/bugnet-hostctl lab exec <id> -- uname -a
  sudo /opt/bugnet/host/current/bugnet-hostctl lab destroy <id>
  ```

  `lab create` prints the id, the version and the end, and takes `--version <image>` for a
  version other than the newest ready one. `lab exec` runs one argv with no shell, for at most 10
  minutes, prints at most 1 MiB of stdout, then `exit <code>`.
- Work that changes the whole host runs only while it is cordoned with no live production VM: a
  kernel or sysctl change, a manual restart of the core, any raw Firecracker run. Cordon, then wait
  for production VMs to end or end them through the router:

  ```sh
  sudo /opt/bugnet/host/current/bugnet-hostctl cordon --reason 'host work'
  sudo find /var/lib/bugnet-host/vms -maxdepth 1 -name '*.json' -exec cat {} + |
      jq -s '[.[] | select(.deployment == "main" and .state != "gone")] | length'
  ```

  A cordon other than the window stops `router-worker`'s heartbeat, so the outside check pages
  once its grace passes (set on the outside check, not recorded here): that is expected. A ship
  keeps the cordon, and so does a restart of the core by hand
  (`/var/lib/bugnet-host/cordons.json`). After one, still read `status` and cordon again if the
  reason is gone and the work goes on (13.2).
- `bugnet` stays out of the `kvm` and `lxd` groups, and `/opt/lab/bin` stays removed
  (`setup-host.sh --after-lab` ran on 2026-12-04). `setup-host.sh --lab` is never run again: once
  the daemon is shipped, `check-host.sh` fails while the lab is open.
- `check-host.sh` fails while a firecracker process runs outside the VM scopes
  (`firecracker-outside-core`).
- Never end a paid VM with `bugnet-hostctl destroy`. The router reads a `destroyed` VM of a ready
  placement as Bugnet's own outage and refunds it. End paid sandboxes through the router
  (`bugnet-ops placement end` or `abuse end`).

### 13.12 Abuse complaints

Every VM leaves from `62.210.129.131`, so a complaint about a sandbox reaches OneProvider and then
Bugnet. A complaint gives a time and a source port, and the port names the VM. Slot N owns the
108 source ports from `10000 + 108 x N` (at `max_vms` 512). A port under 10000 is the host's own
traffic, not a sandbox's. The host's own connections (updates, time, the heartbeat, image pulls)
also take ports from 32768 to 60999, its ephemeral range, which lies inside the blocks of slots
210 to 472. So for a port there, check the destination too: an Ubuntu mirror, a time server, the
heartbeat service, GHCR or GitHub points at the host itself, and `whois` would still name the VM
in that slot.

1. **Read the complaint.** Note the time in UTC, the source port, the destination and what was
   seen. The source address must be `62.210.129.131`.
2. **Name the VM**, on the server, with the time in RFC 3339:

   ```sh
   sudo /opt/bugnet/host/current/bugnet-hostctl whois <port> 2026-12-08T03:12:45Z
   ```

   It prints the VM id, or `no VM held port <port> at <time>`. A record stays 24 hours after its
   VM ends, so `whois` answers only for VMs that ended less than a day ago. For an older
   complaint, `(port - 10000) / 108` names the slot alone, and nothing keeps which VM held it.
   List the `self` placements live at that time on the VPS, judge from the complaint, and tell
   the founder:

   ```sh
   cd / && sudo runuser -u postgres -- psql -XA -d bugnet -c "
     select id, package_id, ready_at, terminated_at, termination_reason from placements
     where provider = 'self' and ready_at <= '<time>'
       and coalesce(terminated_at, now()) >= '<time>' order by ready_at"
   ```
3. **Read its record** for the placement and the end:

   ```sh
   sudo jq '{client, deployment, labels, created_at, ended_at, state, end_reason, evidence}' \
       /var/lib/bugnet-host/vms/<id>.json
   ```

   The `placement` label is the router's placement id. `client` `dev-client` or `lab` is Bugnet's
   own test, not a user's.
4. **Find the placement and payer**, on the VPS. It prints the state, the payer, the extension
   payers and the end reason:

   ```sh
   sudo bugnet-ops abuse find <placement id>     # or self:<id>
   ```

5. **End it with the matching reason.**
   - The detector already ended it (`end_reason` `abuse_scan`, `abuse_flood`, `abuse_mining` or
     `abuse_spoof`): the router classed it through `abuse.self_abuse`, `control_lost` today, so
     no refund and a strike on each payer. A second strike in 24 hours blocks the wallet for a
     week. Nothing more is needed unless the complaint shows abuse worth a block now.
   - The complaint shows abuse, whether it still runs or has ended: end it as `abuse`, which
     refunds nothing, blocks every payer for `abuse_block_for` and, with `stop_live_on_abuse`,
     ends their other live placements. On an ended placement it blocks the payers and keeps the
     money as it was:

     ```sh
     sudo bugnet-ops abuse end <placement id> --note '<complaint id>: <what was seen>'
     ```

   - It looks like a mistake, such as honest traffic, and still runs: end it with a refund of the
     unused time, `sudo bugnet-ops placement end <placement id> --refund --note '...'`. One that
     has ended needs nothing more.
6. **Answer OneProvider** with what was done, in plain words, for example:

   > The traffic from 62.210.129.131, source port <port>, at <time> UTC came from one customer's
   > disposable sandbox. We ended that sandbox at <time> UTC and blocked the account that paid for
   > it. Each sandbox on this server is watched every 10 seconds and cut off once it crosses a
   > threshold for scanning, flooding, mining or forging its source, and outbound mail ports,
   > private ranges and known mining pools are dropped.

   Leave out what the founder has not confirmed. The OneProvider account is the founder's.

### 13.13 Regular duties

**Weekly: the capacity look** (spec 8.6). Never a page; it tells when the start line needs moving
or a second server is due.

1. On the server, the state now, and how many live VMs are paused:

   ```sh
   sudo /opt/bugnet/host/current/bugnet-hostctl status
   sudo find /var/lib/bugnet-host/vms -maxdepth 1 -name '*.json' -exec cat {} + |
       jq -s '[.[] | select(.state == "running" and .paused)] | length'
   ```

2. On the VPS, the week's starts that found no room, and the `self` placements a memory reclaim
   or a host OOM ended (`full_refund`):

   ```sh
   cd / && sudo runuser -u postgres -- psql -XAt -d bugnet -c "
     select count(*) filter (where failure_reason in ('capacity_full', 'candidates_exhausted')),
            count(*) filter (where provider = 'self' and full_refund),
            count(*) filter (where provider = 'self')
     from placements where created_at > now() - interval '7 days'"
   ```

3. In the heartbeat service, the week's fail pings that carried `starts held for CPU pressure`
   or `ended memory_reclaim`.
4. `curl -s https://bugnet.sh/api/stats | jq '.servers[] | select(.provider == "self")'` shows
   whether each size reads `available` now.

Reclaims on most days, or starts often held or refused, mean the start line or the server's size
needs a look. Measured capacity at the cut, idle VMs without the router's boot steps
(2026-12-07): `canary` 508 (the count cap), `2x2` 296, `2x4` 177, `4x8` 94, `4x12` 79 (12,873 of
13,210 MiB used). Through the router's boot steps the start line held at 174 idle small
sandboxes (2026-12-08).

**Monthly:** a new image version with fresh templates (13.4), and the mining-pool list (5.6), which
reaches the server with the next `ship-host.sh`.

**Yearly:** the API's certificates, a month before their end (13.7).
