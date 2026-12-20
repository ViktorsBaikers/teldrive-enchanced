# B6 Windows readiness and NOT-RUN checklist

Schema: b6-windows-v1

| key | value |
| --- | --- |
| status | executed — run 45141840057 FAILED at Windows test execution; build and vet passed |
| workflow | `rclone-enchanced/.github/workflows/b6-windows.yml` |
| run_id | 45141840057 |
| repository | `ViktorsBaikers/rclone-enchanced`, branch `b6-windows-proof` |
| tested_commit | f181412774f26813d2d8491e9b271e30151211de |
| conclusion | failure |
| artifact | `b6-windows-evidence` |
| artifact_rclone_exe_sha256 | 1a21c2d678eaed7bdb89d06d447bd612dd9a50257b21a039dd2438f3cdbe9d80 |
| runner | `windows-latest` (Windows Server 2025) |
| go_toolchain | go1.27.4 |
| fork_version | v0.1.0-enchanced |
| build_snapshot_marker | `unknown-ci` — the repository variable `B6_BUILD_SNAPSHOT` was not set for this run |
| build_dirty | false |
| production_change | none |
| accepted_boundary | PORT-02 accepted as NOT-RUN on 2026-11-23; eight Windows test failures deferred to a dedicated portability effort; no mount/playback claim |

This document now records a real `windows-latest` execution. Earlier local evidence came
from a Linux host cross-compiling for `windows/amd64`; that was build evidence only. The
CI run proves compilation, `vet`, and the start of targeted package test execution on
Windows. It does **not** prove a native mount, a media read, Plex context, Docker
Desktop, or PostgreSQL on Windows.

## Observed CI run

The workflow ran on `windows-latest` for commit `f18141277` and uploaded the
`b6-windows-evidence` artifact. This is the re-run after the G-01/T-07-31 fail-closed
gate fixes; the earlier runs on `a03b7e5af` and `2a9ebba8` remain in the phase summary
and in `b6-provenance.md` as superseded.

| step | command (sanitized) | observed result |
| --- | --- | --- |
| Windows amd64 build | `go build` for `windows/amd64` with commit/snapshot metadata | PASS — `rclone.exe` built; artifact SHA-256 `1a21c2d678eaed7bdb89d06d447bd612dd9a50257b21a039dd2438f3cdbe9d80` |
| Version output | `rclone.exe version` with greps for version, commit, date, snapshot, dirty | PASS — `rclone v0.1.0-enchanced`, `go1.27.4`, `windows/amd64`, `build/commit f18141277…`, `build/snapshot unknown-ci`, `build/dirty false` |
| Windows vet | `go vet` over the backend and shared packages | PASS — `vet.log` empty |
| Targeted tests | `go test -count=1` over the listed packages | FAIL — eight named tests below |

The test-step failure is a real Windows portability result, not a CI infrastructure
error. The same packages pass on Linux. No source change was made after the run: the
sealed candidate stays at `f18141277`.

### Failing tests and reason category

Eight tests failed in run 45141840057. The earlier nil-cache panic in
`TestB3DirtyFolderFollow` is not reproduced after the CR-01 held-guard fix; that test
now passes on Windows and is no longer listed as a failure.

| package | test | observed failure | reason category |
| --- | --- | --- | --- |
| `vfs` | `TestB3QuarantineRefusesRunningClient` | expected error text `cache root is not quiesced`; got `quarantine root is not a dedicated private cache root: … mode is 0777` | Windows filesystem mode semantics — temp directories are `0777`, not a private root |
| `vfs/vfscache` | `TestB3QuarantineSuccess` | quarantine refused the test root: mode is `0777` | Windows filesystem mode semantics |
| `vfs/vfscache` | `TestB3QuarantineRefusesUnprovenRange` | quarantine refused the test root: mode is `0777` | Windows filesystem mode semantics |
| `vfs/vfscache` | `TestB3QuarantineRefusesUnknownPublication` | quarantine refused the test root: mode is `0777` | Windows filesystem mode semantics |
| `vfs/vfscache` | `TestB3QuarantineRefusesUnrelatedPending` | quarantine refused the test root: mode is `0777` | Windows filesystem mode semantics |
| `vfs/vfscache` | `TestB3QuarantineRefusesSecondRun` | quarantine refused the test root: mode is `0777` | Windows filesystem mode semantics |
| `backend/local` | `TestRemoveThroughPlantedSymlinkBlocked` | `CreateFile` fails with "filename, directory name, or volume label syntax is incorrect" | Windows path/symlink test setup semantics |
| `backend/local` | `TestB1LocalHashReadIdentity/old-close-after-refresh/identity` | rename fails with "Access is denied" | Windows rename-while-open semantics |

These failures belong to Windows portability work, not to the portability claim itself.
They are recorded, not fixed in this phase. Fixing them requires a Windows test-execution
plan with a real Windows host; no source was edited to make the evidence match.

## Prepared checks

Each row is what the workflow executes. The CI outcome is now observed and recorded
above; local cross-verification is kept for history.

| check | command (sanitized) | expected result | status |
| --- | --- | --- | --- |
| Windows amd64 build | `CGO_ENABLED=0 go build -trimpath -buildvcs=false -ldflags "-X …fs.Version=v0.1.0-enchanced -X …fs.BuildCommit=<sha> -X …fs.BuildDate=<commit time> -X …fs.BuildSnapshot=<marker> -X …fs.BuildDirty=false" -o rclone.exe .` | exit 0; SHA-256 recorded in the artifact | PASS — observed in run 45141840057; `1a21c2d678eaed7bdb89d06d447bd612dd9a50257b21a039dd2438f3cdbe9d80` |
| Version output | `./rclone.exe version` with greps for `v0.1.0-enchanced`, `build/commit:`, `build/date:`, `build/snapshot:`, `build/dirty: false` | all greps match; `version.txt` uploaded | PASS — observed `v0.1.0-enchanced`, `go1.27.4`, `windows/amd64`, commit `f18141277…`, snapshot `unknown-ci`, dirty `false` |
| Windows vet | `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go vet ./backend/teldrive/... ./fs/chunkedreader/... ./fs/operations/... ./lib/pool/... ./fs/rc/...` | exit 0; `vet.log` uploaded | PASS — observed, `vet.log` empty |
| Targeted tests | `RCLONE_CONFIG='C:\nonexistent\rclone.conf' GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go test -count=1 ./backend/teldrive/... ./backend/teldrive/tdhash/... ./fs/chunkedreader/... ./fs/operations/... ./fs/rc/jobs ./fs/rc/rcserver ./lib/pool/... ./lib/dircache/... ./vfs/... ./backend/local/...` | all packages PASS or report `no test files`; `test.log` uploaded | FAIL — eight named tests above |
| Sanitized evidence | `actions/upload-artifact@v6`, `if: ${{ !cancelled() }}`, 7-day retention | `version.txt`, `rclone.exe.sha256`, `vet.log`, `test.log`; nothing else | PASS — artifact `b6-windows-evidence` uploaded |

The nonexistent `RCLONE_CONFIG` keeps the generic integration suite in its skip path so
no test reaches a remote endpoint. The workflow carries no secret and no production
address.

## Deferred capabilities

`NOT-RUN` is a recorded outcome, not a pass. Each row names the missing host or
enablement and the future checklist step. The test-execution row carries the real FAIL,
not NOT-RUN.

| capability | outcome | blocker (exact missing host or enablement) | future step |
| --- | --- | --- | --- |
| Windows targeted test execution | FAIL | Run 45141840057: eight tests fail on Windows semantics (`0777` mode, path syntax, rename-while-open). Build and `vet` pass. | Windows portability fix plan |
| Native mount via WinFsp | NOT-RUN | No Windows host with the WinFsp driver; the Actions job installs no filesystem driver and mounts nothing. | W1, W2, W3 |
| Drive-letter and path behavior | NOT-RUN | Windows drive-letter assignment, path normalization, and UNC behavior exist only on a real mounted volume. | W2, W4 |
| Unicode/case/rename/open-file/large-file semantics | NOT-RUN | Requires a real Windows filesystem through the mount: non-ASCII names, case-only collisions, rename while open, and a file above 4 GiB. | W4 |
| Plex service-account context | NOT-RUN | No Windows Plex service account, no Windows mount visible to it. A simulation is not service-context proof. | W5 |
| Docker Desktop running Linux TelDrive | NOT-RUN | `windows-latest` is a Windows-container host without Docker Desktop's Linux engine. | W6 |
| PostgreSQL on Windows | NOT-RUN | No Windows PostgreSQL instance is provisioned in the job. | W7 |
| Production endpoint connectivity | NOT-RUN | Excluded by design: no production key, address, or remote is used. | never in this phase |

## Sanitized checklist for a future Windows host

No tokens, hostnames, channel identifiers, media paths, or session data are recorded.
Replace every `<placeholder>` on the host; keep the result out of Git if it contains
private identifiers.

- **W1 — Install WinFsp.** Install a pinned WinFsp release from its official signed
  installer, reboot if the installer requires it, and record the version and installer
  SHA-256. Do not add WinFsp to the Actions job.
- **W2 — Mount to a dedicated drive letter.** Use a disposable mount point such as
  `<fresh-drive-letter>:` and a separate cache directory. Never touch an existing
  production mount. Record the exact command line, version output, and mount options.
- **W3 — Prove the mount is a mount.** List the mount root, create and delete one file
  under a run-specific directory, and confirm the remote reflects the change. Record
  the mount command plus version output.
- **W4 — Run the file scenario matrix.** Non-ASCII names, case-only renames, rename
  while a handle is open, open/read/write/close, a file above 4 GiB with an independent
  SHA-256, and a read of an existing large media file without modifying it. Record
  PASS/FAIL/NOT-RUN with the command and the error text.
- **W5 — Observe Plex read-only.** Identify the Plex Windows service account, confirm
  the mounted drive is visible in that account's context, and open one known file
  read-only. Do not restart Plex, change its configuration, or start playback. Record
  only the observation; do not claim playback or original quality.
- **W6 — Docker Desktop with a Linux TelDrive container.** Start a disposable Linux
  container with an isolated database and cache, a local Telegram emulator, and a
  unique audit directory. No production database, channel, or mount is attached.
- **W7 — PostgreSQL on Windows.** Start an isolated PostgreSQL instance with a random
  database name and its own data directory. Apply migrations and record the version and
  the schema result. Do not point it at production data.
- **W8 — Classify and retain.** For every step keep PASS/FAIL/NOT-RUN, the command,
  versions, limits, and the stop reason. Publish only sanitized rows.

## Boundaries

- Cross-compilation proves that the Windows binary and test binaries build. It does not
  prove Windows execution, mount behavior, Plex context, Docker Desktop, or PostgreSQL
  on Windows.
- The workflow run proves compilation, `vet`, and a real Windows test attempt. Build and
  `vet` pass; test execution fails on the eight named tests. Test execution is therefore
  FAIL, not NOT-RUN.
- No sealed snapshot digest is claimed for the CI build. The marker is `unknown-ci`;
  a real digest is injected only through the repository variable `B6_BUILD_SNAPSHOT`,
  and none is invented when that variable is empty.
- No push to `main`, tag, release, or image publication happened. Only the branch
  `b6-windows-proof` was pushed.
