# B0 baseline — headless tier

status: COMPLETE
baseline_complete: true
tier: headless-direct-play
targets: approved (operator-approved-headless-b0)
deviation: operator approved headless direct-play instead of manual Plex clients

## Inputs and identity

| Input | Value |
| --- | --- |
| protocol | `b0-protocol.md`, frozen revision recorded in 01-02 |
| provenance | `b0-provenance.md` |
| runtime rclone | v1.75.4-homecloud.2, SHA-256 `fc428540...ba50dd`, VCS modified `true` |
| rclone checkout | `70ab5e0e14fc98532a429d56dd8980738853fe63`, clean |
| teldrive checkout | `1b69a80f90f159d2c110c0b37106d44652067ac1`, dirty |
| teldrive image | `sha256:aeb7071a049882720e4cb6db10c3b48309d082dc0be03cd5fbc8cbd429947f44`, version 2.0.12 |
| Go toolchain | go1.27.4 |
| headless decoder | ffmpeg 7.1.5-0+deb13u1, binary SHA-256 `e8a8d46f5225f3062cec7c07fb145d58ae73c603cb740dcd5bad34bfb54e455a` |

Runtime and checkout are distinct; source/runtime equivalence is not claimed. The earlier provenance `write-back 24h` line is an effective-config receipt from that observation; later evidence shows the live mount at 2h, so this report does not claim production is 24h.

## Recorded evidence

| Artifact | Rows | Result |
| --- | --- | --- |
| `b0-tracer.csv` | 3 | 3 PASS HTTP; 32 MiB upload plus independent full download, matching SHA-256 |
| `b0-http-vfs.csv` | 366 | 334 PASS, 32 FAIL; HTTP 153, VFS 213 |
| `b0-plex.csv` | 12 | 8 API observations PASS; 4 headless coverage cells PASS |
| `b0-headless-playback.json` | — | four concurrent decodes, seeks, mixed transfer |

The r11 series recorded 8/8 PASS with 563,218,808 terminal ledger bytes. Six VFS replay pairs are `cache-replay-origin-active`; they prove sampled-present consistency, not origin-idle warm or cache-hit source.

## BASE matrix

| Requirement | Status | Evidence |
| --- | --- | --- |
| BASE-01 | PASS | HTTP, VFS, standalone transfer and four concurrent headless original-byte decodes; runtime/checkout identities pinned. |
| BASE-02 | PASS | Owned-run ownership/isolation receipts; separate VFS caches. B0 attempts do not open a database at all, so a B0-specific test DB is not applicable; production DB was never accessed. |
| BASE-03 | PASS at approved headless tier | Separate HTTP/VFS layers plus four concurrent headless direct-play decodes with first-frame, stall and seek observations. Plex API registered one session, not four; this is the approved deviation. |
| BASE-04 | PASS at approved headless tier | Tracer and mixed 32 MiB upload/independent download full SHA-256 match; four-stream + transfer overlap recorded; owned namespace purged. |
| BASE-05 | PASS | Targets approved in `b0-targets.md`, bound to this baseline and headless evidence hashes. |

## Headless decoder evidence

| Cell | Result |
| --- | --- |
| four concurrent streams, 30 s | 4/4 PASS; first frame 0.562–0.654 s; 720–750 frames; stall gap ≤0.50 s |
| seek to 300 s, 10 s decode | normal-a 0.813 s, normal-b 0.969 s, normal-c 1.477 s, heavy 1.575 s |
| concurrent heavy seek failure | retained: exit 251, stream ended prematurely; sequential retry passed |
| mixed: four streams + 32 MiB upload/download, 60 s | 4/4 PASS; upload and independent download bytes 33,554,432 each, SHA-256 match; namespace purge exit 0 |
| Plex API aggregate | 1 session observed, not four |

The direct part URLs delivered original bytes and ffmpeg decoded video without server transcode. Plex did not register four client sessions. No real Plex-client session, original-quality Plex UI proof, or four-session Plex overlap is claimed.

## Verdict

B0 is complete at the operator-approved headless-direct-play tier. BASE-01–BASE-05 are supported by the recorded artifacts; the missing real Plex-client sessions are an explicit accepted deviation, not silent PASS. Production was not changed beyond installing the host decoder and writing a disposable owned upload namespace, which was purged.
