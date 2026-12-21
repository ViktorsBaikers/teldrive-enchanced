# B7 — schema compatibility, rollback anchor, pending writes

Status: evidence recorded 2026-11-23. The rollback procedure below is documented and
**NOT EXECUTED**. No production database, container, mount or service was written,
restarted or reconfigured.

Inputs: private second-generation restore dump
(`sha256:6ab178d9666f5d23bb6c0edf30efc981e1bdeaebb8df80aac5cfc9e68ea8d70c`,
136.6 MiB), disposable `postgres:18-alpine@sha256:b6972e11…`, and the previous
production image `sha256:aeb7071a…` already present locally. Private receipts stay
outside Git under the B7 private root.

## Schema compatibility

Command shape (sanitized):

```bash
scripts/b7/schema-compat.sh --restored-dump <private-dump> --out <private-out>
# runs only: docker run --entrypoint /usr/bin/teldrive <image> check
# TELDRIVE_JOBS_RUN_WORKERS=false, filesystem Telegram backend, no `serve`
```

| Field | Observed |
|-------|----------|
| Previous image | `sha256:aeb7071a049882720e4cb6db10c3b48309d082dc0be03cd5fbc8cbd429947f44` |
| Version label | `2.0.12` |
| Target | disposable PostgreSQL 18 cluster, restored production dump |
| Application database / schema | `teldrive` / `teldrive` |
| Application role | `teldrive` (`rolsuper = true` in the restored dump) |
| `check` exit code | `0` |
| Success marker | `application.check.succeeded version=2.0.12` |
| Application migrations before / after | `14` / `14` |
| River migrations before / after | `main 8`, `pro 3` / `main 8`, `pro 3` |
| Applied migrations | none |
| Classification | **PASS** |

At schema 14, the previous binary tolerates the current schema unchanged. It applied no application
or River migration, so it introduces no irreversible rollback step by itself.

## Known limits after the 2.0.19 merge

- The measurement above is for application schema 14. It does not cover migrations 900017–900020 (fork migrations, formerly numbered 17–20 on this branch).
- `scripts/b7/schema-compat.sh compat` proves only that the previous image runs `check`, reports `/health/ready`, and lists the root, with `jobs.run-workers=false`.
- Running the previous image against the forward schema is not safe for catalog bulk operations over 512 rows (SQLSTATE 54000), for completing fork-guarded uploads, or with workers on (event retention, upload and orphan cleanup).
- Rollback safety is therefore not verified.

Migration list (restored snapshot, unchanged by `check`):

- application: goose `version_id` `14` (maximum applied)
- River: line `main` version `8`
- RiverPro: line `pro` version `3`

Sanitized log excerpt:

```text
2026-11-23 15:21:27  ✓ INFO   application.check.succeeded  version=2.0.12
```

## Irreversible steps

Measured for this run: **none**. `check` exited 0 with identical migration versions
before and after, so the previous binary wrote no schema state.

If a future run records `PASS_WITH_MIGRATIONS` or `FAIL`, every applied application
migration (`migrations.version_id` above the before value) and every increased River
line is irreversible for rollback purposes. Rollback then requires restoring the
pre-upgrade PostgreSQL backup instead of down-migrating. The script records each such
entry in `irreversible_steps` of the private receipt.

## Rollback anchor

Captured read-only from the local image and from B0 provenance. No production
container was started, stopped or exec'd.

| Anchor field | Value | Source |
|--------------|-------|--------|
| TelDrive image ID | `sha256:aeb7071a049882720e4cb6db10c3b48309d082dc0be03cd5fbc8cbd429947f44` | observed-local |
| Version label | `2.0.12` | observed-local |
| Revision label | `876f5a22cf03bacf4e694302182137de69d46c9f` | observed-local |
| Created | `2026-11-04T08:28:23Z` | observed-local |
| Repo digest | `ghcr.io/tgdrive/teldrive@sha256:aeb7071a…` | observed-local |
| Config digest (`sha256` of sorted `.Config`) | `9fac1a18e3616f6d665a1da115080ebf547dec793a515bf31746bcc3c1fe2a10` | observed-local |
| rclone binary SHA-256 | `fc4285400de22322708c088b995459ac18fcfa1b8c53dd7b3bc80eb2d1ba50dd` | recorded-B0, not re-observed |
| rclone version | `rclone v1.75.4-homecloud.2` | recorded-B0, not re-observed |
| rclone re-observation | NOT-RUN (`B7_RCLONE_BINARY` not supplied) | — |
| VFS write-back (B0 argv) | `24h` | recorded-B0 |
| VFS write-back (STATE live unit) | `2h` | recorded-STATE, not re-observed |
| Unit comment | `(5s)`, stale against the live `2h` argument | recorded-STATE |

The B0 argv receipt and the newer STATE note disagree on write-back: B0 recorded
`24h`, STATE records the live unit line as `2h` with a stale `(5s)` comment and
PROJECT.md intent of `24h`. Both are recorded; neither was re-observed. Rollback
planning must use `2h` as the dirty-window bound until an operator re-observes it.

B6 candidate #3 is **not** the rollback anchor.

## Pending writes

Measured on the restored cluster (read-only queries):

| Item | Count |
|------|-------|
| `upload_sessions` state `open` | 9 |
| `upload_sessions` state `completing` | 0 |
| `upload_parts` state `stored` | 11859 |
| Live VFS queue | NOT-RUN |

Live VFS queue is NOT-RUN: no `B7_RCLONE_RC_URL` was provided, and the production
RC endpoint was not contacted. The 9 open sessions and 11859 stored parts are a
snapshot of the dump, not live production state.

## Rollback and pending-write procedure (NOT EXECUTED)

Order matters. Every step is operator-run and requires separate permission.

Procedure order: quiesce writers → drain uploads → verify open sessions reach zero →
dirty-cache inventory → backup → stop service → swap identity → validate with `check`
→ serve → restore database only if validation fails.

1. **Quiesce writers.** Stop Plex playback and any rclone copy/move against the
   mount; do not kill the mount yet. Record the time.
2. **Drain uploads.** Let in-flight uploads finish or fail explicitly. Poll
   `upload_sessions` until `open` and `completing` both reach zero; record the poll
   result. The restored snapshot had 9 open sessions and 11859 stored parts, so a
   drain gate is required, not optional.
3. **Verify open sessions reach zero.** A nonzero count blocks rollback: the dump
   would restore sessions whose parts may not exist in the payload.
4. **Capture dirty VFS cache inventory read-only.** Record `rclone rc vfs/queue`
   and `vfs/stats` when RC is enabled; otherwise record the cache root metadata
   only and mark queue contents NOT-RUN. Never delete dirty cache.
5. **Back up.** Run `pg_dumpall` (cluster recovery set: databases, roles, grants,
   extensions) plus a configuration and key-custody copy. Keep the backup outside
   the service container and record its SHA-256. Key material stays in operator
   custody; no value enters Git or this document.
6. **Stop the service.** Stop the TelDrive container/unit. Do not remove the
   PostgreSQL volume.
7. **Swap to the previous identity.** Use image
   `sha256:aeb7071a…` (`2.0.12`) and the rclone binary
   `fc428540…` (`v1.75.4-homecloud.2`), with the matching configuration shape.
8. **Validate before serving.** Run `teldrive check` against the restored database
   with `jobs.run-workers=false`; it may migrate, so the step-5 backup must already
   exist. Record exit code and before/after migration versions.
9. **Serve and verify.** Start `serve` with `jobs.run-workers=false`, then verify `/health/live`, `/health/ready`,
   listing, download, upload, trash/restore and mount read-back. Upload (fork-guarded
   sessions) and trash/restore (bulk operations over 512 rows) are expected to fail; see
   "Known limits after the 2.0.19 merge".
10. **Restore PostgreSQL only if step 8 fails or an irreversible migration ran.**
    Stop the service, restore the step-5 dump, then repeat step 8. Never down-migrate
    by hand.

## NOT-RUN and limits

- Live production VFS queue and dirty-cache bytes: NOT-RUN.
- rclone binary re-hash: NOT-RUN (no local binary supplied).
- Real-key decryption after restore: NOT-RUN (synthetic keys only; RECV-01 stays partial).
- Windows execution and real Plex playback: NOT-RUN (out of scope here).
- The procedure above was not executed; no production mutation occurred.

## Reproduction

```bash
cd teldrive-enchanced
scripts/b7/schema-compat.sh --self-test
scripts/b7/schema-compat.sh --restored-dump <private-dump> --out <private-out>
scripts/b7/schema-compat.sh --mode anchor --out <private-out>
scripts/b7/schema-compat.sh --mode pending-writes --restored-dump <private-dump> --out <private-out>
```

A `FAIL` classification exits nonzero and still writes a receipt with the exit code,
migration snapshots and a sanitized log tail. Interrupting a run removes the
disposable cluster and never modifies the source dump.
