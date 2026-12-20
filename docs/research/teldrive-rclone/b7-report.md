# B7 final report — restore and release readiness

Schema: b7-report-v1

| key | value |
| --- | --- |
| status | PARTIAL — restore and release bundle complete; full acceptance not green |
| candidate | `teldrive-enchanced:b7-candidate-1` = `sha256:25f98067828b0aa19f343cd183ead44897f61f87d2bdb8a52b15e3950e3b900e` (candidate #8) |
| teldrive HEAD | `3d29e86c3f8186a7f53e33cee221d134dcfbd4de` |
| rclone HEAD | `e3616a761dacaf0091e4de697a12f9c6181499c0` |
| seal digest | `72564d5631ae64514b0b9fa0291f1bf0862d84e494488f33c27803329ae8cdc4` |
| teldrive binary SHA-256 | `91c287f6276e9e8b5c6ddc172e2205ea2f8e90092d24a0042e9970cdece99848` |
| rclone binary SHA-256 | `4166f0dea32254fb4f7198f949a488aed4b760f66fd348e76c42f3b8825e6dff` |
| bundle | private local directory, 0700/0600, checksums verify; no push, tag, or publication |
| rollback anchor | production image `sha256:aeb7071a…` (2.0.12); rollout NOT-RUN |

## RECV matrix

| ID | Status | Evidence |
| --- | --- | --- |
| RECV-01 | PARTIAL | Production metadata restored into a disposable PostgreSQL 18: 57,870 active files, 541,148 file parts, 0 orphan file parts, 9 open upload sessions, 11,859 stored parts, 0 orphan upload parts; `pgcrypto` and `pg_trgm` present; application 14 / River 8+3 migrations match the dump. Synthetic-key encrypted canary survived a DB-plus-payload restore with an identical SHA-256 and a wrong-key 500 control. Real-key recovery is NOT-RUN; the operator procedure is in `b7-restore.md`. |
| RECV-02 | FAIL | Build, metadata, vulnerability gate (0 reachable findings after the otel update), Docker, mount (six scenes with independent move then download and full SHA-256), and the targeted suite passed. Race suite failed for missing operator B2 private inputs. Rclone quicktest/racequicktest fail only `cmd/nfsmount` because the host cannot mount NFS; the wrapper contract regression was fixed in `848efc05`. Full project check failed on the same B2 inputs and one mobile Playwright test. Baseline repeat is NOT-RUN. Playback is NOT-RUN. |
| RECV-03 | PASS | Manifest-bound cleanup removed nothing because no owned isolated resource remained; release inputs survived; dirty VFS cache and media inventories were unchanged. `handover: none existed`. |
| RECV-04 | PASS | Private bundle contains both sealed binaries, `image.tar`, build receipt, vulnerability summary, SBOM, schema-compat receipt, cleanup receipt, acceptance and rollback documents, `release-manifest.json`, and verifying checksums. Rollback plan names the production anchor, schema compatibility, irreversible steps, and the pending-write procedure. Rollout, restart, and publication are NOT-RUN. |

handover: none existed

## Gate detail

| gate | outcome | note |
| --- | --- | --- |
| restore + SQL invariants | PASS | disposable PG18, one production dump, deleted after a verified second-generation dump |
| encrypted canary | PASS | synthetic keys only; production encrypted object NOT-RUN |
| schema compatibility | PASS | previous 2.0.12 `check` exit 0; migrations unchanged; no irreversible step |
| build reproducibility | PASS | two builds, byte-identical native binaries |
| image build | PASS with layer difference | binary inside image identical across runs |
| metadata binding | PASS | `verify-metadata.sh` exit 0 |
| Docker TelDrive + PostgreSQL | PASS | disposable containers |
| native mount, six scenes | PASS | independent SHA-256 equality |
| targeted backend suite | PASS | `go test ./backend/teldrive/... ./fs/chunkedreader/... ./vfs/...` |
| vulnerability gate | PASS | `vuln-candidate8-…`; 0 reachable findings in both modules; `GO-2026-6974` cleared by the OpenTelemetry update `e3616a76`; image scan 0 |
| race suite | **FAIL** | missing `B2_ISOLATION_APPROVAL` / `B2_PAIRED_RESTORE_INPUT` |
| rclone quicktest/racequicktest | **FAIL (environment)** | only `cmd/nfsmount`; host cannot mount NFS |
| full project check | **FAIL** | integration B2 inputs and mobile `viewers.spec.ts:918` |
| baseline repeat | NOT-RUN | no approved measurement series was executed |
| original-quality playback | NOT-RUN | no playback session |
| Windows execution | FAIL / NOT-RUN | Actions run `45141840057` failed eight tests; mount/Plex/Docker/PostgreSQL NOT-RUN |
| production rollout | NOT-RUN | requires separate permission |

## D-20 closure

| ID | Result | Regression reference |
| --- | --- | --- |
| WR-04 | fixed — seal no longer hides untracked source under a generic cache exclusion | `./scripts/b6/seal-snapshot.sh --self-test` |
| WR-05 | fixed — every Dockerfile `FROM` digest is parsed and compared | `./scripts/b6/seal-snapshot.sh --self-test` |
| WR-06 | fixed — rclone commit/date/dirty/snapshot bound to the receipt | `./scripts/b6/verify-metadata.sh --self-test` |
| WR-07 | fixed — vulnerability gate scans the receipt-bound sealed source and fails on dirty/mismatch | `./scripts/b6/vuln-gate.sh --self-test` |
| WR-08 | fixed — mount read failure is classified separately from wrong bytes | `rclone-enchanced/scripts/b6/linux-mount-check.sh --self-test` |
| WR-09 | fixed — one `snapshot_sha256` content-digest semantic across receipts | `./scripts/b6/linux-docker-check.sh --self-test` |
| WR-10 | fixed — `march` preserves lookup and listing errors via `errors.Join` | `go test ./fs/march -run 'Lookup\|Error' -count=1` |
| IN-01 | fixed — one held-guard persistence helper; CR-01 regression green | `go test ./vfs/vfscache -run 'B3\|Held\|Guard' -count=1` |
| IN-02 | fixed — unused ordered-ticket method removed or delegated | `go test ./internal/events ./internal/api -run 'Ticket\|Identity\|Bearer' -count=1` |
| IN-03 | fixed — malformed bearer credential ID returns `ErrInvalidIdentity` | `go test ./internal/api -run 'Identity\|Bearer' -count=1` |
| IN-04 | fixed — caller-owned output directory mode is never changed | `./scripts/b6/linux-docker-check.sh --self-test` |
| IN-05 | fixed — `--server-url` state stays under the private root; one key line only | `rclone-enchanced/scripts/b6/linux-mount-check.sh --self-test` |

Additional regression references:

- `bash -n teldrive-enchanced/scripts/b7/*.sh`
- `./scripts/b7/cleanup-check.sh --self-test`
- `./scripts/b7/release-bundle.sh --self-test`
- `go test ./scripts/baseline -count=1`
- `go test ./cmd/teldrive -run '^TestVersionOutput$' -count=1`
- `go test ./backend/teldrive -run 'TestB2RCAdmissionCompletionRaces' -count=1`

## Release limitations

- `RECV-01` cannot be full PASS without an operator-run restore using the real production key set.
- The vulnerability gate is now PASS: the OpenTelemetry update (`e3616a76`, otel v1.47.0 / otelhttp v0.72.0) cleared the reachable `GO-2026-6974` advisory. A required-module advisory remains present but unreachable and is documented, not blocking.
- The race and integration suites require operator-owned B2 private restore material.
- The mobile PDF viewer test fails consistently; it is pre-existing and unrelated to B7 source changes.
- `cmd/nfsmount` cannot run on this host because NFS mounting is unavailable.
- Original-quality Plex playback, Windows mount/Plex/Docker/PostgreSQL execution, and production rollout remain NOT-RUN.
- The dirty VFS cache and the media library were never deleted or flushed.

## Bundle

The private bundle was assembled from the final candidate and its checksums verify with `sha256sum -c checksums.sha256`. It is local only: no registry push, tag, publication, or deployment occurred. The rollback procedure in `b7-rollback.md` was written, not executed.
