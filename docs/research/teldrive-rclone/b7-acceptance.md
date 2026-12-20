# B7 final acceptance evidence

Schema: b7-acceptance-v1

| key | value |
| --- | --- |
| plan | 08-10 |
| status | PARTIAL — candidate #8 passes build/metadata/vuln/Docker/mount/targeted; race, rclone (nfsmount), and full check are red |
| candidate | `teldrive-enchanced:b7-candidate-1` = `sha256:25f98067828b0aa19f343cd183ead44897f61f87d2bdb8a52b15e3950e3b900e` (candidate #8) |
| teldrive HEAD | `3d29e86c3f8186a7f53e33cee221d134dcfbd4de` |
| rclone HEAD | `e3616a761dacaf0091e4de697a12f9c6181499c0` (otel update) |
| seal digest | `72564d5631ae64514b0b9fa0291f1bf0862d84e494488f33c27803329ae8cdc4` |
| teldrive binary SHA-256 | `91c287f6276e9e8b5c6ddc172e2205ea2f8e90092d24a0042e9970cdece99848` |
| rclone binary SHA-256 | `4166f0dea32254fb4f7198f949a488aed4b760f66fd348e76c42f3b8825e6dff` |
| host | Linux 6.18.63-tkg-vanilla-eevdf x86_64 |
| impact limits | 180 s per trial, 8 GiB per series — no measurement exceeded them |

## Candidate #8 re-seal (final; supersedes #5 and #4)

Sealed after the wrapper-check fix (`848efc05`) and the OpenTelemetry update (`e3616a76`, clears `GO-2026-6974`), into `b7-candidate-5`; build receipt PASS with byte-identical native binaries.

| gate | outcome | evidence |
| --- | --- | --- |
| native builds, two runs | PASS | byte-identical; teldrive `91c287f6…`, rclone `4166f0de…` |
| image build | PASS with layer difference | image `sha256:25f98067…`; binary inside image identical across runs |
| metadata binding | PASS | `b6/verify-metadata.sh` exit 0 |
| vulnerability gate | PASS | `vuln-candidate8-…`; 0 reachable findings in both modules; image scan 0 |
| Docker TelDrive + PostgreSQL 18 | PASS | `docker-candidate8-20261124T104456Z/linux-docker-receipt.json` |
| native mount, six scenes | PASS | `docker-candidate8-20261124T104456Z/mount/receipt.json` |
| targeted backend suite | PASS | `targeted-candidate8-20261124T104518Z/receipt.json` |
| rclone quicktest/racequicktest | **FAIL (environment only)** | `rclone-candidate8-20261124T104600Z`; only `cmd/nfsmount`, host cannot mount NFS |
| race suite | **FAIL** | `race-candidate8-20261124T105025Z`; missing operator B2 private inputs |
| full project check | not re-run on #8 | the #4 failures below remain the latest full-check evidence |

## Gate results on candidate #5 (historical)

| gate | outcome | evidence |
| --- | --- | --- |
| native builds, two runs | PASS | byte-identical teldrive and rclone binaries |
| image build | PASS with layer difference | binary inside image identical across runs; base layers equal; application layer differs |
| metadata binding | PASS | `b6/verify-metadata.sh --self-test` and candidate receipts |
| vulnerability reachability + SBOM + image scan | PASS | `vuln-candidate4-20261123T153820Z/summary.txt` |
| Docker TelDrive + PostgreSQL 18 | PASS | `docker-candidate4-20261123T153930Z/linux-docker-receipt.json` |
| native mount, six scenes | PASS | `docker-candidate4-20261123T153930Z/mount/receipt.json` |
| targeted backend suite | PASS | `targeted-candidate4-20261124T090548Z/receipt.json` |
| race suite (`go test -race -tags=integration ./...`) | **FAIL** | `race-candidate4-20261124T090736Z/receipt.json`; failing tests named in the receipt |
| rclone `make quicktest` | **FAIL** | `rclone-candidate4-20261124T090634Z`; 8 packages failed on the wrapper check, fixed post-seal in `848efc05`; remaining: nfsmount env, teldrive flake |
| rclone `make racequicktest` | **FAIL** | same receipt; exit 2 |
| full project check | **FAIL** | `gates-check-20261123T153133Z`; integration and UI commands non-zero |

### Race suite failure

The race profile runs `./scripts/test-postgres.sh go test -race -tags=integration ./...`. It exits 1 with named failing tests (`TestEmbeddedTracksMigrationCanRunAgain`, `TestB2LifecycleRestoredDatabase`, `TestB2LegacyDestinationRestore`, `TestB2RestoredRecovery`, and the upload/statistics integration tests). The cause is the missing operator-owned B2 private inputs (`B2_ISOLATION_APPROVAL` expired; `B2_PAIRED_RESTORE_INPUT` not supplied). This is an environment prerequisite, not a B7 source regression. The gate is recorded FAIL, never PASS.

### Rclone suite failure

The original candidate #4 run exited 2 with eight packages failing on `Missing Fs wrapper for ScopedChangeNotify` (`backend/archive`, `backend/chunker`, `backend/combine`, `backend/compress`, `backend/crypt`, `backend/hasher`, `backend/union`, `cmd/nfsmount`). The generic suite required every wrapper to expose the fork-added scoped notifier, which contradicts the B3 contract that opaque wrappers must not advertise scoped correctness.

Fix committed in `rclone-enchanced` as `848efc05`: `ScopedChangeNotify` is now in `unwrappableFsMethods` (`fstest/fstests/fstests.go`). After the fix, a full `go test ./...` run leaves only two failing packages:

| package | result | cause |
| --- | --- | --- |
| `cmd/nfsmount` | FAIL | environment cannot mount NFS (`fsconfig() failed: NFS: mount program didn't pass remote address`); not a code regression |
| `backend/teldrive` | flaky | `TestB2RCAdmissionCompletionRaces/ready_waiter` failed once under parallel load; passes 3/3 standalone |

The wrapper contract regression is closed. The rclone gate is still not green because of the NFS environment limit and one load-sensitive flake.


### UI suite failure

`bun run --cwd ui test` exits 1. `[mobile] e2e/viewers.spec.ts:918` fails 3/3 attempts: the PDF reader dialog never appears, so `Next PDF page` is absent. The `[chromium]` variant at line 860 was flaky and passed on retry; 67 tests passed, 1 skipped. No UI file changed in B7, so this is a pre-existing mobile-viewport defect. It is recorded FAIL.

## Mount scenes — independent move then separate download

Every scene runs `rclone move`, then an independent download and full SHA-256 comparison. All six match.

| scene | bytes | outcome | SHA-256 (prefix) |
| --- | --- | --- | --- |
| empty | 0 | PASS | `e3b0c44298fc1c14…` |
| unicode | 60 | PASS | `efce9b3373087d47…` |
| case | 76 | PASS | `Case.txt=381494d…` |
| rename | 50 | PASS | `66d116242724a81e…` |
| rename-open | 67,108,864 | PASS | `ea62356aae9d8bb1…` |
| large | 134,217,728 | PASS | `4926336c9b04cfb2…` |

The mount receipt records `vfs-write-back: 24h`, `vfs-cache-mode: writes`, and `allow_other: false`. No production mount was used.

## Plex service-context observation — PASS (read-only)

| observation | method | result |
| --- | --- | --- |
| Plex host process identified | host PID `260132` | PASS |
| Mount present in Plex namespace | `/proc/<pid>/mountinfo` | PASS — exactly one `fuse.rclone` entry, source `teldrive:` |
| Mount root listable from Plex context | listing through `/proc/<pid>/root/<MOUNT_ROOT>` | PASS — `Anime`, `Movies`, `Music` |
| Existing file stat | one regular file | PASS — size 74 bytes, mode 664 |
| Existing file read | first 16 bytes | PASS — 16 bytes returned |

Boundary: this observes the existing production mount visible to the live Plex process. It is not the disposable test mount, and it is not playback.

## NOT-RUN and accepted limitations

| item | status | reason |
| --- | --- | --- |
| original-quality playback: NOT-RUN | NOT-RUN | No playback session was started; Plex API aggregates and mount reads are not playback proof (D-08) |
| four-session overlap with upload/download | NOT-RUN | Same playback limitation |
| Windows test execution | FAIL | Actions run `45141840057`: build and vet passed, eight targeted tests failed |
| Windows native mount, WinFsp, drive letters, Unicode, case, rename, large files | NOT-RUN | No Windows host; accepted PORT-02 limitation (D-10) |
| Windows Plex service account | NOT-RUN | No Windows mount or service account |
| Docker Desktop Linux engine | NOT-RUN | No Docker Desktop host |
| PostgreSQL on Windows | NOT-RUN | No Windows PostgreSQL instance |
| Cross-compilation as execution | NOT-RUN | Windows amd64 binary was built, never executed; it is not presented as execution |
| DIAG-06 systemd comment edit | NOT-RUN | Operator declined the edit; units and arguments unchanged (D-11) |
| Production rollout, restart, image/mount replacement | NOT-RUN | Requires separate permission (D-12, D-15) |

## Verdict

Candidate #8 passes build, image, metadata, vulnerability, Docker, mount, and targeted gates. It does not pass the race, rclone (`cmd/nfsmount` environment), or full-check gates. `RECV-02` is therefore **not PASS**; the gaps are recorded above rather than converted to PASS.
