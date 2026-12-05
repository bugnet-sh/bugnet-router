# Production runbook

How to deploy and redeploy Bugnet by hand, in order, with what each command prints. Commands come
from the scripts beside this file, the Payments and website deploy notes, and the commands run in
the production deploy of 2026-11-09. Where a command is adapted from one of those, the text names
the form it follows. [README.md](README.md) explains why each piece is built the way it is; this
file is the order of operations.

Production is one VPS: Hostinger, Ubuntu 26.04.1 on x86_64, 1 vCPU, about 4 GB RAM, 48 GB disk,
`62.72.21.74` and `2a02:4780:c:ab47::1`. It is also the test VPS that fronts the Mac on the
`*.dev.bugnet.sh` names ([tunnel.md](tunnel.md)).

Placeholders used below: `<v>` a version, `<old>` the version before it, `<admin>` the admin
login on the VPS. A path marked *workspace* is in the private Bugnet workspace, not in this
repository.

## Owners

Owners are agent sessions, and a session's name changes when it restarts. When this file says
"Ask <owner>", the fact is not written down anywhere yet: ask the session that owns the area now.

| Area | Owns | Session on 2026-11-16 | Earlier names |
| --- | --- | --- | --- |
| Router | Router, edges, egress, sessions and secrets roles, `ship.sh`, `deploy.sh`, `check.sh` | bugnet-e3 | bugnet-d7, bugnet-ad |
| Payments | Payments and `vps-install.sh` | bugnet-81 | bugnet-22, bugnet-77 |
| Gateway | MCP gateway, the x402 index, the bridge `@bugnet/mcp`, the secret page | bugnet-07 | bugnet-ea, bugnet-4b |
| Website | The website `bugnet.sh` and the session page | bugnet-a8 | bugnet-7f, bugnet-17 |
| Demo | Demo filming; the founder sets production freezes | none | bugnet-65 |

## Live versions on 2026-12-01

| Part | Version |
| --- | --- |
| bugnet-router, bugnet-edges, bugnet-run, bugnet-proto | release `20261201-1950-f0d0896`: `f0d0896`, `109942f`, `3ddbadb`, `233441f` (deployed 2026-12-01 19:56Z from `deploy/prod` in `lanes/c1`; payment windows with migration 00031 since `20261201-0854-d38d9c4`; GPU on Lium since `20261117-1724-d81e4a5`) |
| Gateway | `8e64c44` (deployed 2026-12-01 05:49Z with internal `deploy/gateway/deploy.sh`; pay link fixes, payment windows built with `[payments] windows` off) |
| Payments | `f88af40` (deployed 2026-11-16 06:59Z; router refunds under 1000 micros are kept, pricing D4) |
| Website | `7ea89c6` (`bugnet-website@20261117T180039Z-7ea89c6`) |
| Secret page | `cf4988b` (bugnet-gateway) |
| Session page | `58e9754` (bugnet-website `packages/session-page/release/58e9754/dist`, installed 2026-11-10 14:23) |
| Bridge | `@bugnet/mcp` 0.1.2 on npm |
| Base image | `2026.11.3` (E2B templates `bugnet-2026-11-3-2x2`, `-4x8`) |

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

**Ports differ from the README.** README sections 7 and 11 say admin SSH on 22 and the SSH
gateway on 2222: that was the plan for a separate production server. Production is the test VPS,
so [site.toml](site.toml) wins: admin SSH on 2222, the SSH gateway on 2201.

### 1.1 Feature switches in production (2026-11-16)

A change to any of these is a commit to [config/router.toml](config/router.toml) and a ship (5.6),
or, for Payments and the gateway, a release of that service.

| Switch | State | Where |
| --- | --- | --- |
| Placement providers | boat, e2b, boxd; lium for GPU packages alone (since 2026-11-17) | `router.toml` `providers`, `gpu_order = ["lium"]` |
| GPU (Lium) | 8 single-GPU sizes T4 to H100, 3 pods at most, never secrets, previews or SSH; the Lium balance pays every run and must cover each pod's time to removal and each slot's sold window, at least 15 minutes each. From the windows release one start can prepay up to `max_gpu_window` (110 minutes): about $17.40 with no pod and $34 with three H100 windows running (F1). The founder chose no top-up on 2026-12-01, which means `max_gpu_window = "10m"` at the ship, GPU windows off and today's 15 minutes | `[lium]`, `[[lium.sizes]]`, `[images.lium]`; `LIUM_API_KEY`, `LIUM_SSH_SEED` in `router.env` |
| Previews | boat, e2b, boxd | `[previews] providers` |
| Sealed secrets and x402 | boat, e2b, boxd (x402 pays only on a provider listed here) | `[secrets] providers` |
| SSH into a sandbox | off: no provider | `[ssh] providers = []` |
| x402 | on in the router, the gateway and Payments | `[x402] enabled`; gateway `[x402]`; Payments `[x402]` |
| x402 shared hosts | none: the 13 reviewed services each have their own host | `[x402] allowed_shared_hosts`, written from `/etc/bugnet/router-x402-index.json` |
| Prices | official cost + 10%, a live quote held 45 minutes | `[pricing]`, `[pricing.overhead]` |
| Start windows | from the windows release: one payment buys 10 to 120 minutes of a CPU package, priced by the same rule over the window. GPU windows ship off (`max_gpu_window = "10m"`, F1, see the Lium row): a GPU start stays 10 minutes until a Lium top-up and a settings ship raise it to 110. No user can buy a window until Payments turns `minutes_claim` on | `[pricing] max_window`, `max_gpu_window` |
| Hedged starts | off (pricing D5) | `[hedge] enabled = false` |
| Warm pools | none | no `[pools]` table |
| Reserve | built; the gateway never calls it | none |
| Traces | off in the router and the gateway | no `[traces]` table |
| Provider webhooks | off | no `[hooks]` table |
| Loopback rule for egress 9443 | on since 2026-11-17: haproxy and the router only (pick 3a) | `bugnet-nft.service`; `check.sh loopback` |
| Router backups | the database and `/etc/bugnet/keys` every night at 03:15 UTC and before each deploy, encrypted with age (pick 2a) | `bugnet-router-backup.timer`; section 5.7 |
| Payments `[router]` claims | on: `get_order`, `check_payer`, `token_payer_claims`, `allowance_claim`, `token_issued_at`, `fee_claim` (since 2026-11-14 01:19 UTC); `minutes_claim` off until the windows release is live, then Payments turns it on (bugnet-04) | `/etc/bugnet/payments.toml` `[router]` |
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

After:

- [ ] `sudo /opt/bugnet/check.sh x402` passes.
- [ ] No secret value was printed, pasted or committed.
- [ ] `/etc/bugnet/keys/` backed up off the VPS, encrypted, after any key change.
