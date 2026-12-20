# B6 Linux Docker and Plex readiness

Schema: b6-linux-v1

| key | value |
| --- | --- |
| status | PASS — Docker path exercised; Plex observed read-only. Final candidate rerun on `teldrive-enchanced:final-1` is recorded at the end of this document. |
| plan | 07-05 |
| host | Linux 6.18.63-tkg-vanilla-eevdf x86_64 |
| container_runtime | Docker 29.10.0 |
| go_toolchain | go1.27.4 linux/amd64 |
| snapshot_sha256 | 8d8dd3c28823ae30489682f21cecd03e5636dcdd44158831ec90736801a0617f |
| snapshot_seal_sha256 | cbe7f6077f3fc7422d5ab28cdb6941897f8952b2716104544a3a9118e11fddf5 |
| server_image_tag | `teldrive-enchanced:build-docker-1` |
| server_image_digest | `sha256:b7a2ed1b657ace939a69faeba92f849df863fc4106922710e3e381fd3efde494` |
| postgres_image | `postgres:18-alpine@sha256:b6972e1115a4ff8eba5d7f7d19184926d1e16d7d1136ae1e1a7ebf286da0f015` |
| run_window | 2026-11-22T21:40:12Z → 2026-11-22T21:40:16Z (4 s) |
| impact_limits | 180 s, 8 GiB (limits of impact, not targets) |
| production_change | none |

`snapshot_sha256` is the digest of the sealed snapshot manifest (`snapshot.sha256`).
`snapshot_seal_sha256` is the SHA-256 of that manifest file. The receipt records both,
plus `snapshot_path` in private state only.

Only sanitized facts appear here. No API key, token, database URL, container identity,
private absolute path, mount path, or media file name is published.

## Docker TelDrive and PostgreSQL — PASS

A fresh snapshot was sealed after the plan 04 dependency bump, then a test image was
built from that exact snapshot. Containers ran under unique `b6-<run>-*` names on an
isolated network with an explicit environment allowlist. Nothing was inherited from the
caller environment; the script refuses to run when `TELDRIVE_*` production variables are
present. PostgreSQL used an ephemeral `127.0.0.1::` binding, a random database, and
schema `b6_probe`. TelDrive ran with `TELDRIVE_TELEGRAM_BACKEND=filesystem` and a local
root under the private work directory.

| check | command (sanitized) | result |
| --- | --- | --- |
| Snapshot sealed | `./scripts/b6/seal-snapshot.sh --out <private-run-root> --base-image-from-dockerfile Dockerfile` | PASS — exactly one `snapshot-*` directory; manifest digest `8d8dd3c2…` |
| Image built | `./scripts/b6/build-repro.sh --snapshot <snapshot> --native teldrive --image --image-tag teldrive-enchanced:build-docker` | PASS — tag `build-docker-1`, digest `sha256:b7a2ed1b…` |
| Script syntax | `bash -n scripts/b6/lib.sh scripts/b6/linux-docker-check.sh` | PASS — exit 0 |
| Network and containers | `docker network create <b6-net>`, `docker run … postgres:18-alpine@sha256:b6972e11…`, `docker run … teldrive-enchanced:build-docker-1` | PASS — isolated network, no host network, no privileged mode, `--user 1000:1000` |
| Liveness | `curl -fsS http://127.0.0.1:<port>/health/live` | PASS — 200 |
| Readiness | `curl -fsS http://127.0.0.1:<port>/health/ready` | PASS — 200 |
| API readiness | `curl -fsS http://127.0.0.1:<port>/api/health/ready` | PASS — 200 |
| Authenticated identity | `curl -fsS -H 'X-Api-Key: <redacted>' http://127.0.0.1:<port>/api/v1/me` | PASS — 200, `user_id` 1001 |
| Cleanup | `docker rm -f <b6-*>` and `docker network rm <b6-net>` | PASS — containers and network removed |

The bootstrapped key was generated locally, stored in a 0600 environment file under a
0700 private root, and used once. It is not recorded in this document, the receipt, or
any log line. The receipt lives in private state, mode 0600, outcome `PASS`.

Environment allowlist applied to the TelDrive container:

```
TELDRIVE_DATABASE_URL TELDRIVE_DATABASE_SCHEMA TELDRIVE_SECURITY_SIGNING_KEY
TELDRIVE_SECURITY_DATA_KEY TELDRIVE_TELEGRAM_BACKEND TELDRIVE_TELEGRAM_LOCAL_ROOT
TELDRIVE_HTTP_ADDRESS
```

Scope of this result: service startup, schema application, readiness, and one
authenticated API request against a disposable local Telegram emulator. It does not
exercise Telegram, a mount, or any media path.

## Plex service-context read-only observation — PASS (read-only)

Observation of the running Plex process, without changing it.

| observation | method (sanitized) | result |
| --- | --- | --- |
| Plex host process identified | host PID `257653` | PASS |
| Mount present in Plex namespace | `/proc/<plex-pid>/mountinfo` | PASS — exactly one `fuse.rclone` entry, source `teldrive:` |
| Mount root listable from Plex context | directory listing through `/proc/<plex-pid>/root/<mount>` | PASS — listing succeeded |
| Existing file stat | `stat` of one existing regular file under that root, same uid | PASS — size 6148 bytes, mode 664 |
| Existing file read | first 16 bytes of the same file | PASS — read succeeded |

Boundary of this result:

- The observed mount is the **existing production mount** visible to the live Plex
  process. It is **not** the new disposable test mount; that mount did not exist during
  this observation and was never claimed to be reachable by Plex.
- No playback was started. No media session, original-quality confirmation, or
  transcode decision was observed.
- Nothing was written, mounted, unmounted, restarted, or reconfigured. No Plex setting,
  library, or configuration file was touched.
- Only `/proc` inspection, one directory listing, one `stat`, and a 16-byte read were
  performed.

## NOT-RUN rows

`NOT-RUN` is a recorded outcome, not a pass. Each row names the missing host or
enablement.

| capability | outcome | blocker | future step |
| --- | --- | --- | --- |
| New test mount accessed by Plex | NOT-RUN | The disposable test mount was never created or attached to Plex in this plan. | plan 07-06 |
| Playback / original-quality session through Plex | NOT-RUN | Requires an operator playback session; none was started, by design. | operator session, later phase |
| WinFsp native mount | NOT-RUN | No Windows host with the WinFsp driver. | W1–W4 in `b6-windows-not-run.md` |
| Windows drive-letter, Unicode, case, rename, large-file semantics | NOT-RUN | Requires a real Windows mounted volume. | W2, W4 |
| Windows Plex service account | NOT-RUN | No Windows Plex service account or Windows mount. | W5 |
| Docker Desktop Linux engine | NOT-RUN | No Docker Desktop host. | W6 |
| PostgreSQL on Windows | NOT-RUN | No Windows PostgreSQL instance. | W7 |
| Real Telegram backend | NOT-RUN | Excluded by design; the run used the filesystem emulator, no Telegram credential or channel. | never in this phase |
| Production database or cache touched | NOT-RUN | Excluded by design and by the environment allowlist. | never in this phase |
| Windows CI execution of the B6 workflow | FAIL | Run `45141840057` on `windows-latest`: build and vet passed, eight targeted tests failed; see `b6-windows-not-run.md`. | B7 or a dedicated Windows portability plan |

## Boundaries

- The Docker result proves a disposable Linux TelDrive/PostgreSQL pair starts, migrates,
  reports readiness, and authenticates one API request. It does not prove Telegram
  transport, a mount, or media throughput.
- The Plex result proves the existing production mount is present and readable from the
  live Plex process namespace. It does not prove access to the new test mount and does
  not prove playback.
- The 4-second run finished far inside the 180-second and 8 GiB impact limits; reaching
  either limit would have ended the run.
- No production service was stopped, started, restarted, or reconfigured. No image was
  replaced. No push, tag, or release happened.

## Native mount (Linux) — PASS

Plan 07-06 exercises the native rclone mount against a second disposable TelDrive. Every
run first validates the plan 07-05 receipt: outcome `PASS`, `snapshot_path` equality, the
snapshot seal digest, `server_image_tag`, and `server_image_digest` against
`docker image inspect`. Any mismatch exits before a mount exists. The rclone binary is
built from the same sealed snapshot; its artifact digest must match the build receipt.

| key | value |
| --- | --- |
| plan | 07-06 |
| run_window | 2026-11-22T21:58:59Z → 2026-11-22T21:59:20Z (21 s) |
| snapshot_sha256 | `8d8dd3c28823ae30489682f21cecd03e5636dcdd44158831ec90736801a0617f` |
| snapshot_seal_sha256 | `cbe7f6077f3fc7422d5ab28cdb6941897f8952b2716104544a3a9118e11fddf5` |
| rclone_artifact_sha256 | `50da15b311d37e0ed595748d49c26a37b1af7d5b42acbe5f087b779d908f219f` |
| rclone_version | `rclone v0.1.0-enchanced` |
| go_toolchain | `go1.27.4` linux/amd64 |
| server_image_tag | `teldrive-enchanced:build-docker-1` |
| server_image_digest | `sha256:b7a2ed1b657ace939a69faeba92f849df863fc4106922710e3e381fd3efde494` |
| mount_options | `--vfs-cache-mode writes --vfs-write-back 24h --dir-cache-time 1s --attr-timeout 1s` |
| isolation | private `rclone.conf` (0600), private VFS cache, private mountpoint, no `allow_other` |
| impact_limits | 180 s, 8 GiB (limits of impact, not targets) |
| limit_state | `none` — no limit fired; total 402653556 logical bytes |
| production_change | none |

Commands, sanitized:

```
./scripts/b6/linux-mount-check.sh --snapshot <snapshot> --receipt <07-05-receipt> \
  --image teldrive-enchanced:build-docker-1 --out <private-out> \
  --scene empty --scene unicode --scene case --scene rename --scene rename-open --scene large
rclone mount td: <private-mountpoint> --vfs-cache-mode writes --cache-dir <private-cache> \
  --vfs-write-back 24h --dir-cache-time 1s --attr-timeout 1s
rclone move <private-mountpoint>/<file> td:verify/<scene>
rclone copy td:verify/<scene> <private-download>
```

Every scene writes through the mount, forces the upload with `rclone move` (the 24-hour
write-back setting is unchanged), then downloads through a separate rclone process and
compares the full SHA-256 with the locally generated source.

| scene | operation | outcome | bytes read | bytes written | elapsed | SHA-256 (independent download) | limit state |
| --- | --- | --- | --- | --- | --- | --- | --- |
| empty | zero-byte file, move, copy | PASS | 0 | 0 | 0 s | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` | none |
| unicode | `тест-😀.bin`, exact-name listing, move, copy | PASS | 60 | 60 | 1 s | `efce9b3373087d476bf3b8ac081d36b979420a9a9b3cb9a05e450ddbdb6a37ae` | none |
| case | `Case.txt` and `case.txt`, both listed, move, copy | PASS | 76 | 76 | 1 s | `Case.txt=381494dc33b06800fd6f6a858abeab8b055026267336d5d85aec203afa65a242 case.txt=88eb92c22b82fc687cfe09226710ea38e993324066803bab387bce5a57ff509e` | none |
| rename | folder `dir-a`→`dir-b`, file `file.txt`→`renamed.txt`, move, copy | PASS | 50 | 50 | 0 s | `66d116242724a81e4c2f455fb949158492ef89f36c4bf18191dcbde5328db436` | none |
| rename-open | 32 MiB file opened, renamed by a second process, open read hashed, move, copy | PASS — open read preserved the original bytes | 67108864 | 67108864 | 4 s | `ea62356aae9d8bb1dee72f814a50886270683e99fa1c57c7daa3f619e442d99b` | none |
| large | exactly 64 MiB, move, full independent copy | PASS | 134217728 | 134217728 | 6 s | `4926336c9b04cfb2123acf02fff6d5f3156896b19c2f031ee63ed3627d26f92b` | none |

Scene semantics:

- `empty`: the independent download is zero bytes; SHA-256 equals the empty-input hash.
- `unicode`: the mount listing and the downloaded name match `тест-😀.bin` byte for byte.
- `case`: both case-distinct names survive the mount, move, and download with different
  content hashes.
- `rename`: the file is read from the new path after both renames and matches the original
  content hash.
- `rename-open`: the file descriptor is opened before the rename; the read completes with
  the original bytes. A clean read failure with a recorded error was the only accepted
  alternative; neither a hang nor mixed content occurred. The 32 MiB open read is outside
  the byte ledger, which covers mount write, move read/upload, and download.
- `large`: size through the mount is exactly 67108864 bytes and the full SHA-256 matches.

Ledger: 201326778 bytes read and 201326778 bytes written (402653556 total), 21 s elapsed,
`limit_state` `none`. The run is far inside the 180-second and 8-GiB limits; reaching
either would have ended it and recorded `seconds` or `bytes`.

Cleanup: the private mountpoint was unmounted with `fusermount3 -u`, the rclone mount
process exited, the `b6-*` containers and network were removed, and the private work root
was deleted. No `b6-*` container, network, mountpoint, or work directory remained.

### Native mount NOT-RUN rows

| capability | outcome | blocker | future step |
| --- | --- | --- | --- |
| New test mount accessed by Plex | NOT-RUN | The mount exists only for the run and is never attached to Plex. | out of 07-06 scope |
| Real Telegram backend under the mount | NOT-RUN | Excluded by design; the run used `TELDRIVE_TELEGRAM_BACKEND=filesystem`. | never in this phase |
| Playback or original-quality session | NOT-RUN | No playback was started. | operator session, later phase |
| Windows WinFsp mount, Unicode/case/rename/large-file semantics | NOT-RUN | No Windows host with WinFsp; see `b6-windows-not-run.md`. | W2, W4 |

`--vfs-write-back 24h` stayed in effect for the whole run; immediate test sending used
`rclone move` rather than a write-back change. The production mount was not inspected,
replaced, written to, or unmounted.

## Final candidate rerun — `teldrive-enchanced:final-1`

Plan 07-08 reran both Linux gates against the final sealed candidate. The identity
below is the one used by every final evidence row in `b6-report.md`.

| key | value |
| --- | --- |
| snapshot_sha256 | `c02fa31d2b79c4b41e14f7b2d188109acb38f752af6d13ac183a609a69ee9a04` |
| snapshot_manifest_digest | `05cc3edf0b0a9a5ba59bf096f0012562fbee35d4c4cfffa5f9b26d9f7d3a229e` |
| teldrive_artifact_sha256 | `2cc4a8082759ecb5e8d58108be20139bb4f6f0489ae6f6edb8d7c7a2af7543ac` |
| rclone_artifact_sha256 | `59797af8b80ff58800217e2a81d01c205213a5e50e640551725635f53ff9d2ba` |
| server_image_tag | `teldrive-enchanced:final-1` |
| server_image_digest | `sha256:379ccdf1091019db567ddc7a94dfb1c8da3ded41cf58633ab3820e3febbbbfd0` |
| go_version | `go version go1.27.4 linux/amd64` |
| rclone_version | `rclone v0.1.0-enchanced` |
| docker_run_window | 2026-11-23T08:48:18Z → 2026-11-23T08:48:22Z (4 s) |
| mount_run_window | 2026-11-23T08:48:33Z → 2026-11-23T08:48:45Z (12 s) |
| impact_limits | 180 s, 8 GiB (limits of impact, not targets) |
| production_change | none |

Docker check: `PASS`. Isolated PostgreSQL and TelDrive started on a fresh `b6-*`
network with an explicit environment allowlist; `/health/live`, `/health/ready`, and
`/api/health/ready` returned 200; one authenticated `/api/v1/me` call returned 200.
Both containers and the network were removed.

Mount matrix: `PASS`, 6 scenes, 201326778 bytes read and 201326778 bytes written,
`limit_state` `none`. The rclone binary was built from the same snapshot and its digest
matches the final receipt.

| scene | operation | outcome | bytes read | bytes written | elapsed | independent SHA-256 |
| --- | --- | --- | --- | --- | --- | --- |
| empty | zero-byte file, move, copy | PASS | 0 | 0 | 0 s | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| unicode | `тест-😀.bin`, exact-name listing, move, copy | PASS | 60 | 60 | 0 s | `efce9b3373087d476bf3b8ac081d36b979420a9a9b3cb9a05e450ddbdb6a37ae` |
| case | `Case.txt` and `case.txt`, both listed, move, copy | PASS | 76 | 76 | 1 s | `Case.txt=381494dc33b06800fd6f6a858abeab8b055026267336d5d85aec203afa65a242 case.txt=88eb92c22b82fc687cfe09226710ea38e993324066803bab387bce5a57ff509e` |
| rename | folder and file renames, move, copy | PASS | 50 | 50 | 0 s | `66d116242724a81e4c2f455fb949158492ef89f36c4bf18191dcbde5328db436` |
| rename-open | 32 MiB file opened, renamed by a second process, open read hashed, move, copy | PASS — open read preserved the original bytes | 67108864 | 67108864 | 3 s | `ea62356aae9d8bb1dee72f814a50886270683e99fa1c57c7daa3f619e442d99b` |
| large | exactly 64 MiB, move, full independent copy | PASS | 134217728 | 134217728 | 4 s | `4926336c9b04cfb2123acf02fff6d5f3156896b19c2f031ee63ed3627d26f92b` |

`--vfs-write-back 24h` stayed in effect; immediate sending used `rclone move`. The
production mount was not inspected, replaced, written to, or unmounted. The plan 07-05
and 07-06 sections above remain pre-grouping functional evidence; this section is the
final-commit identity used in the requirement report. It was re-run after the
G-01/T-07-31 fail-closed gate fixes on commits `c18f028` / `f18141277`.

