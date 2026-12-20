# B6 portability, dependency, and upstream report

status: final — bound to `teldrive-enchanced:final-1`
production_change: none
publication: none

PORT-01: PASS
PORT-02: NOT-RUN
PORT-03: PASS
PORT-04: PASS

This report closes phase 07 on the final sealed candidate. Every **final-candidate**
evidence row (build, metadata, image, Docker/PostgreSQL, Linux mount, vulnerability,
upstream) uses one identity schema bound to the final receipt: snapshot seal digest,
both native artifact SHA-256 values, server image digest, Go version, and rclone
version. The private receipt is referenced by artifact identity, never by host path.

Windows CI rows are a **separate evidence class**: they bind only the tested commit
`f18141277` and the explicit marker `build/snapshot=unknown-ci`. They make no final
snapshot, final image, or mount claim. The Docker and mount receipts record the subset
of final-receipt fields they exercise and are cross-checked against the final receipt;
their rows in this report use the final-receipt identity values above.

## Identity schema

| field | value |
| --- | --- |
| snapshot_sha256 | `c02fa31d2b79c4b41e14f7b2d188109acb38f752af6d13ac183a609a69ee9a04` |
| snapshot_manifest_digest | `05cc3edf0b0a9a5ba59bf096f0012562fbee35d4c4cfffa5f9b26d9f7d3a229e` |
| teldrive_artifact_sha256 | `2cc4a8082759ecb5e8d58108be20139bb4f6f0489ae6f6edb8d7c7a2af7543ac` |
| rclone_artifact_sha256 | `59797af8b80ff58800217e2a81d01c205213a5e50e640551725635f53ff9d2ba` |
| server_image_tag | `teldrive-enchanced:final-1` |
| server_image_digest | `sha256:379ccdf1091019db567ddc7a94dfb1c8da3ded41cf58633ab3820e3febbbbfd0` |
| go_version | `go version go1.27.4 linux/amd64` |
| rclone_version | `rclone v0.1.0-enchanced` |
| teldrive_commit | `c18f028e12fe284fbf4bec258a02d8d119729b7b` |
| rclone_commit | `f181412774f26813d2d8491e9b271e30151211de` |

Both working trees were clean at seal time (`teldrive_dirty=false`,
`rclone_dirty=false`). The snapshot seal file is the receipt's `snapshot_sha256`; the
manifest digest above is the value embedded in the artifacts. This candidate is the
third seal: candidate #2 was replaced after the fail-closed gate fixes, which added
`c18f028` (unknown-severity findings block the build) and `f18141277` (missing or
failed Windows execution fails the upstream gate closed).

## PORT-01: PASS — reproducible build and honest metadata

| evidence | identity | outcome |
| --- | --- | --- |
| Two independent native builds | teldrive `2cc4a808…`, rclone `59797af8…` | PASS — identical bytes in both runs |
| Two independent UI builds | manifest `5b79b9d1…` | PASS — identical sorted dist manifest |
| Two image builds | image ids `sha256:379ccdf1…`, `sha256:e059afd3…` | PASS_WITH_LAYER_DIFFERENCE — identical embedded binary and base layers; application layer differs |
| Image labels | `teldrive-enchanced:final-1` | PASS — revision, version, base name/digest, snapshot, dirty labels non-empty and matching |
| Binary metadata | teldrive `c18f028e…`, rclone `f18141277…` | PASS — commit, snapshot digest, `dirty=false` reported by both binaries |

The image is reproducible everywhere the gate claims: embedded binary, UI manifest,
base layers, and declared labels. It is not claimed byte-identical by image ID; the
final `COPY` layer differs. The earlier pre-grouping build, candidate #1, and candidate
#2 remain historical evidence in `b6-provenance.md`; all are superseded by this
re-sealed candidate.

## PORT-02: NOT-RUN — Windows mount and service context unproven

Linux Docker and the native Linux mount pass on the final identity. Windows test
execution ran on a real runner and **failed**; Windows mount, Plex context, Docker
Desktop, and PostgreSQL on Windows were not exercised. A green Linux matrix does not
close a Linux/Windows portability requirement.

| check | identity | outcome |
| --- | --- | --- |
| Disposable Docker TelDrive + PostgreSQL, Linux | `teldrive-enchanced:final-1`, postgres digest-pinned | PASS — live/ready/api-ready 200; authenticated `/api/v1/me` 200 |
| Native rclone mount matrix, Linux | rclone `59797af8…`, `final-1` | PASS — 6 scenes, 201326778 bytes read/written, `limit_state` none |
| Windows build, Windows Server 2025 | commit `f18141277…` | PASS — `rclone.exe` `1a21c2d6…` |
| Windows vet | commit `f18141277…` | PASS — `vet.log` empty |
| Windows targeted test execution | run 45141840057 | FAIL — see named tests below |

Windows test execution failure (run 45141840057, artifact `b6-windows-evidence`):

| package | tests | reason category |
| --- | --- | --- |
| `vfs` | `TestB3QuarantineRefusesRunningClient` | Windows temp-dir mode `0777` rejected as a private cache root |
| `vfs/vfscache` | `TestB3QuarantineSuccess`, `TestB3QuarantineRefusesUnprovenRange`, `TestB3QuarantineRefusesUnknownPublication`, `TestB3QuarantineRefusesUnrelatedPending`, `TestB3QuarantineRefusesSecondRun` | Windows temp-dir mode `0777` rejected as a private cache root |
| `backend/local` | `TestRemoveThroughPlantedSymlinkBlocked`; `TestB1LocalHashReadIdentity/old-close-after-refresh/identity` | Windows path syntax on symlink setup; rename-while-open "Access is denied" |

Eight tests failed. The earlier nil-cache panic in `TestB3DirtyFolderFollow` is not
reproduced after the CR-01 held-guard fix; that test now passes on Windows.

Deferred capabilities. Each row is a recorded outcome, not a pass.

| capability | outcome | blocker |
| --- | --- | --- |
| Windows native mount via WinFsp | NOT-RUN | No Windows host with the WinFsp driver; the Actions job installs none |
| Windows drive-letter, Unicode, case, rename/open-file, large-file semantics | NOT-RUN | Requires a real Windows mounted volume |
| New test mount accessed by Plex | NOT-RUN | The disposable mount is never attached to Plex |
| Playback / original-quality Plex session | NOT-RUN | No operator playback session was started |
| Windows Plex service-account context | NOT-RUN | No Windows Plex service account or Windows mount |
| Docker Desktop with a Linux TelDrive container | NOT-RUN | `windows-latest` has no Docker Desktop Linux engine |
| PostgreSQL on Windows | NOT-RUN | No Windows PostgreSQL instance is provisioned |
| Real Telegram backend under any gate | NOT-RUN | Excluded by design; runs use the filesystem emulator |
| Windows dependency scan | NOT-RUN | No Windows runner scan in this phase |

The Linux mount details are in `b6-linux.md`; the Windows run and the remaining NOT-RUN
checklist are in `b6-windows-not-run.md`.

**Accepted boundary (operator decision, 2026-11-23):** PORT-02 is accepted as NOT-RUN
with the eight Windows test failures named above. Windows mount, Plex-on-Windows,
Docker Desktop, and PostgreSQL-on-Windows remain unproven. The Windows test defects are
not waived as PASS; they are deferred to a dedicated Windows portability effort. No
Windows mount or playback claim is made.

## PORT-03: PASS — dependency reachability and RiverPro assessment

| evidence | identity | outcome |
| --- | --- | --- |
| Source-mode reachability, teldrive | final source | PASS — 0 reachable findings |
| Source-mode reachability, rclone | final source | PASS — 0 reachable findings |
| Image scan and SBOM | `final-1` | PASS — 0 grype findings, DB 2026-11-23T06:28:32Z, CycloneDX SBOM present |
| Binary symbol presence | both final artifacts | supplementary — `GO-2026-5932` (`golang.org/x/crypto`), call path not proven |
| CI vulnerability gate | run 45141837232, artifact `b6-vuln-report` | PASS — conclusion `success`, summary PASS, teldrive source-mode findings 0 |
| Fail-closed self-test | `vuln-gate.sh --self-test` | PASS — critical and high block, medium and low record, unknown severity blocks |
| RiverPro assessment | pinned pseudo-version | PASS — license, source availability, support, and used functionality recorded; residual risk accepted |

Details, fixed versions, and the RiverPro table are in `b6-dependency-risk.md`. Gateway
fails closed on reachable High/Critical findings, unknown severity, or an unpinnable
tool.

## PORT-04: PASS — fork fixes separated from upstream changes

| evidence | identity | outcome |
| --- | --- | --- |
| Upstream selection gate | fork delta, commit groups | PASS — empty selection classified; gate demonstrated on the fork delta |
| Group classification | backend and shared paths | PASS — a commit touching a shared path fails classification |
| Selected upstream updates | range, resume/hash, SSE, Windows checks | PASS for the exercised Linux paths; Windows test execution FAIL is recorded under PORT-02 |
| Full gate with accepted Windows boundary | `upstream-gate.sh --full --accept-windows-not-run --reason …` | PASS — exit 0; row recorded `NOT-RUN (accepted)` |

The selection is deterministic and closed. Upstream work remains additive; no blind
merge was performed. The gate fails closed without a passing Windows proof or an
explicit non-empty acceptance reason. Details are in `b6-upstream.md`.

## Limits

- Windows execution is represented by build, vet, and a failed test step. It is never
  described as a passing portability gate.
- The Plex observation in `b6-linux.md` is read-only and concerns the existing
  production mount, not the disposable test mount; no playback is claimed.
- Linux mount coverage is a native FUSE mount against a disposable server. Windows
  mount semantics are not inferred from it.
- Only Linux amd64 image reproducibility was evaluated.
- No image, binary, tag, or release was published. No production service, database,
  channel, or mount was touched.

## Evidence index

| file | content |
| --- | --- |
| `b6-provenance.md` | final commits, snapshot, artifact digests, supersession wording |
| `b6-linux.md` | Docker, Plex observation, Linux mount matrix, final candidate rerun |
| `b6-windows-not-run.md` | observed Windows CI run, failing tests, NOT-RUN checklist |
| `b6-dependency-risk.md` | vulnerability gate, fixed versions, RiverPro risk, CI record |
| `b6-upstream.md` | upstream selection and classification gate |
