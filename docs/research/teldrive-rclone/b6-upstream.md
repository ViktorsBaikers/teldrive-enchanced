# B6 upstream separation record

status: verified
date: 2026-11-23
upstream_base: rclone v1.76.0
upstream_state: no upstream change applied in this phase
production_change: none
remote_change: none (local commits only)

## Identity

| Item | Value |
| --- | --- |
| rclone fork HEAD | `f181412774f26813d2d8491e9b271e30151211de` |
| rclone upstream base | `v1.76.0` (`e982ff36668f5130d94b4f70409babb3d964df42`) |
| Fork commits after the base | 26 (25 checked commits plus one integration merge) |
| Fork delta files after the base | 89 |
| TelDrive fork HEAD | `c18f028e12fe284fbf4bec258a02d8d119729b7b` |
| TelDrive history length | 739 commits, fork-only repository with no upstream remote |
| Private gate receipt SHA-256 | `fed1abe78ead3ae3bcab5b6cf5d9ecb7e542b76a785efd81a407fe192aafff1a` |

The private receipt records every command, exit status, and timed result. It is stored
outside Git under the private B6 state directory. Only its digest appears here.

## Commit groups

Every checked commit belongs to one primary group. A commit may carry docs or tests as
adjacent files, but it may not mix `backend` with `shared` paths. Runtime junk
(`vfs/vfs`, `vfs/vfsMeta`) is excluded and may not be the only content of a commit.
`docs-tests` also carries repository tooling, workflows, and generated release docs.

### rclone fork commits added by the grouping pass

| Commit | Group | Subject |
| --- | --- | --- |
| `2e50a9575` | docs-tests | feat(07-07): add closed upstream path and contract gate |
| `96adbf984` | shared | feat(07-07): add shared guarded-write and admission contract |
| `af9df3070` | shared | fix(07-07): fence directory cache namespace across invalidation |
| `b394caf4e` | backend | feat(07-07): add guarded uploads, admission, and scoped SSE |
| `1fe7dbd70` | shared | fix(07-07): bind local hash provenance to the opened file identity |
| `894d3b81b` | shared | fix(07-07): reconcile admission before copy, sync, and march decisions |
| `120e0ee2c` | shared | fix(07-07): keep pooled readers and reopened transfers consistent |
| `756d6686b` | shared | fix(07-07): scope VFS invalidation and hold unsafe dirty state |
| `f62d87eaa` | shared | fix(07-07): report RC job liveness and parse bracketed remotes |
| `2a9ebba85` | docs-tests | docs(07-07): document fork operation and TelDrive guarantees |
| `a03b7e5af` | shared | fix(07-08): unlock held guard on proof failure and fix evidence gates |
| `f18141277` | docs-tests | fix(07-08): fail closed on missing or failed Windows execution |

### rclone commits published before the grouping policy

| Commit | Group | Subject |
| --- | --- | --- |
| `d972a5037` | backend+shared (legacy) | feat: added teldrive remote |
| `8482d2f9b` | docs-tests | ci: fix Docker image + plugin publishing |
| `0b439c0c3` | backend | feat: add teldrive v2 spec |
| `ecbe1de6f` | docs-tests | chore: release v1.75.2 |
| `7c71e41a6` | backend+shared (legacy) | teldrive: hash uploads while streaming |
| `6bbe347ea` | backend | teldrive: add channel_id option |
| `ddd4d031c` | backend | teldrive: add ListR fast-list support |
| `4539ab2ae` | backend | teldrive: preserve resumable uploads on abort |
| `8eb97fcde` | shared | fs: prevent parallel read hangs |
| `70ab5e0e1` | merge | Merge upstream rclone v1.76.0 with Teldrive and stability fixes |
| `56cc4b567` | shared | feat(07-02): report fork build provenance |
| `ccc46bd23` | docs-tests | chore(07-03): add test-branch Windows build and test workflow |
| `9054b724d` | docs-tests | feat(07-06): add native Linux mount scene harness |
| `ecf3aa8b2` | docs-tests | feat(07-06): add rename-while-open and 64 MiB mount scenes |

The two legacy commits mix backend and shared paths. They were published before the
grouping policy, and D-12/D-13 prohibit rewriting published history. They remain explicit
classifier exceptions. A new mixed commit fails. The merge commit is an integration point
and is skipped; it is not a unit of authorship.

### TelDrive commits added by the grouping pass

| Commit | Group | Subject |
| --- | --- | --- |
| `55a9255` | contract | feat(07-07): publish guarded upload and ordered event contract |
| `6370cec` | database | feat(07-07): add lifecycle receipts, ordered events, and guarded uploads |
| `8cf0e6e` | lifecycle+tests | feat(07-07): add lifecycle receipts and ordered event delivery |
| `26cc410` | uploads | feat(07-07): persist guarded uploads and verify publication integrity |
| `987a8d2` | API | feat(07-07): expose lifecycle, ordered events, and stream completion |
| `5fd2aa7` | domains | feat(07-07): reconcile catalog, channels, and jobs with lifecycle state |
| `ea28c94` | UI+docs | docs(07-07): document lifecycle behavior and upload integrity |
| `c18f028` | tooling | fix(07-08): block reachable findings with unknown severity |

Contract artifacts were generated from their sources with the pinned generators
(TypeSpec `1.17.0`, ogen `v1.24.0`, sqlc `v1.30.0` plus `patchsqlc`). No generated file
was edited by hand. The sqlc regeneration step replaced the prior `v1.31.1` provenance
header with the pinned `v1.30.0` header; no query body changed.

## Gate results

| Area | Outcome | Command | Exact meaning |
| --- | --- | --- | --- |
| Classification | PASS | `./scripts/b6/upstream-gate.sh --classify-only --base v1.76.0` | 25 commits checked, 1 merge skipped, 2 documented legacy exceptions, 0 failures. Every new commit has one primary group. |
| Range | PASS | `go test -count=1 ./backend/teldrive/...` | The full TelDrive backend suite passes, covering range reads, admission, guarded writes, and upload boundaries. |
| Resume/hash | PASS | `go test -run 'TestB1|TestUpload|TestUnknownSizeResume|TestBlockHashes|TestTreeHash' ./backend/teldrive ./backend/teldrive/tdhash` | Resumable-upload identity, part acknowledgement, streaming hash coverage, and the client tree-hash oracle pass. |
| SSE | PASS | `go test -run 'TestB3SSE' ./backend/teldrive` | Scoped notification, replay barrier, expiry, outage, and typed-exit tests pass. |
| Shared suites | PASS | `go test ./fs/chunkedreader/... ./fs/operations/... ./lib/pool/... ./fs/rc/... ./vfs/...` | The shared contracts named by D-14 pass: chunked reader, operations, pool, RC, VFS cache, and writeback. |
| Server tree-hash | PASS | `teldrive-enchanced: go test -count=1 ./internal/treehash/...` | The server side of the 16 MiB BLAKE3 block/tree contract still matches its test vectors. |
| Windows build | PASS | `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -buildvcs=false -o rclone.exe .` | The fork compiles for Windows amd64. This is compilation, not execution. |
| Windows vet | PASS | `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go vet <contract packages>` | Static checks pass for backend/teldrive, chunkedreader, operations, pool, and RC. |
| Windows test-compile | PASS | `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go test -c` for the b6-windows package set | 19 package test binaries compile for Windows. No test binary ran on Windows. |
| Windows execution | FAIL | `.github/workflows/b6-windows.yml` on `windows-latest`, run `45141840057` | Build and vet passed; the targeted test step failed eight tests (Windows temp-dir mode `0777`, symlink path syntax, rename-while-open access denied). A Linux host cannot execute the Windows binaries, so this row is the observed Actions result, not a local claim. No PASS is claimed. |
| Windows execution acceptance | NOT-RUN (accepted) | `./scripts/b6/upstream-gate.sh --full --accept-windows-not-run --reason "PORT-02 accepted NOT-RUN 2026-11-23; Windows CI failure recorded"` | The gate exits 0 only through the explicit acceptance path. It records the row as `NOT-RUN (accepted)` and echoes the operator reason; without a passing Windows proof or this flag the gate fails closed. |

The private receipt for this table is matched by the digest in the Identity section. The
observable checks pass. The one unobservable row is recorded as `NOT-RUN (accepted)`
with its blocker and operator reason, never converted into a pass. The gate now fails
closed: a missing or failed Windows execution proof exits non-zero unless the explicit
acceptance flag is supplied.

## Empty upstream selection

D-11 keeps the fork on `v1.76.0`; no newer upstream tag was selected and no upstream
commit was applied. The selection is empty.

An empty selection is PASS, not NOT-RUN. The observed facts are:

- `git ls-remote --tags upstream refs/tags/v1.76.0` returns tag object `7172b5fb6...`
  peeling to `e982ff36668f5130d94b4f70409babb3d964df42`.
- The local `v1.76.0` peels to the same commit.
- No upstream change is present in this phase, so there is nothing to accept or reject.

The contract gate still ran on the fork delta of 26 commits and 89 files. That demonstrates
readiness for the next upstream selection without claiming an upstream merge.

## Future upstream update procedure

1. Fetch upstream tags and choose one exact tag newer than `v1.76.0`. Record its peeled
   commit hash.
2. List the commits and paths between the current base and that tag. Classify each path
   against the contract set in D-14.
3. Apply upstream changes per commit and per path on top of the fork. Resolve conflicts in
   the affected files deliberately. Do not merge upstream wholesale and do not rebase the
   fork history.
4. Run `./scripts/b6/upstream-gate.sh --full --base v1.76.0`. The command must exit 0
   with a passing Windows execution proof. If Windows cannot be executed, the command
   exits 0 only with `--accept-windows-not-run --reason "<non-empty>"`, which records
   the row as `NOT-RUN (accepted)`.
   Its receipt records the classification and every contract result.
5. Trigger the `b6-windows` workflow on the same commit. Validate the uploaded evidence
   before changing the Windows execution row from NOT-RUN to PASS. Cross-compilation alone
   is never execution proof.
6. Record the new HEADs, upstream tag, commit-to-group table, and gate rows in this file.
   Update the recorded base only after the gate and the Windows execution row are settled.

Prohibited at every step: blind merge of an upstream branch, rebase of fork commits,
patch files applied outside Git, hand edits to generated manuals or contract artifacts,
pushes to `main` or release refs, tags, and upstream pull requests.

## Boundaries

- The rclone fork keeps merge-based history. No rebase, patch file, or upstream pull
  request was created.
- Both module working trees are clean. Runtime junk and private evidence remain untracked
  and ignored.
- The private receipt, raw logs, and evidence artifacts stay outside Git and are not
  reproduced here.
- Windows mount, Docker Desktop, PostgreSQL on Windows, and Plex service context remain
  outside this row set and retain their prior NOT-RUN status.
