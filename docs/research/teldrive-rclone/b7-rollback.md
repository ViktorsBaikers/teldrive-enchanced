# B7 rollback plan

Schema: b7-rollback-v1

| key | value |
| --- | --- |
| plan | 08-12 |
| status | READY — procedure written, **not executed** |
| rollback anchor | production TelDrive image `sha256:aeb7071a049882720e4cb6db10c3b48309d082dc0be03cd5fbc8cbd429947f44` (2.0.12) |
| anchor source | observed locally during plan 08-03, read-only |
| candidate | private B7 bundle only; no rollout permission exists |

## Anchor

| item | value | source |
| --- | --- | --- |
| TelDrive image ID | `sha256:aeb7071a049882720e4cb6db10c3b48309d082dc0be03cd5fbc8cbd429947f44` | observed-local |
| Version label | `2.0.12` | observed-local |
| Revision label | `876f5a22cf03bacf4e694302182137de69d46c9f` | observed-local |
| Created | `2026-11-04T08:28:23Z` | observed-local |
| Repo digest | `ghcr.io/tgdrive/teldrive@sha256:aeb7071a…` | observed-local |
| Config digest | `9fac1a18e3616f6d665a1da115080ebf547dec793a515bf31746bcc3c1fe2a10` | observed-local |
| rclone binary SHA-256 | `fc4285400de22322708c088b995459ac18fcfa1b8c53dd7b3bc80eb2d1ba50dd` | recorded-B0 |
| rclone version | `rclone v1.75.4-homecloud.2` | recorded-B0 |
| rclone re-observation | NOT-RUN (`B7_RCLONE_BINARY` not supplied) | — |
| VFS write-back (B0 argv) | `24h` | recorded-B0 |
| VFS write-back (live unit) | `2h` | recorded-STATE, not re-observed |
| Unit comment | `(5s)`, stale against the live `2h` argument | recorded-STATE |

The B6 candidate is not the rollback anchor. The anchor is the observed production identity above.

## Schema compatibility

- Previous production image `2.0.12` ran `check` against a fresh restore of the current schema in isolation.
- Result: exit 0, `application.check.succeeded version=2.0.12`.
- Application migrations: 14 → 14. River: `main 8` and `pro 3` unchanged. Zero migrations applied.
- Irreversible steps measured for this run: **none**. The previous binary wrote no schema state.
- A future forward migration that drops or rewrites a column is irreversible for rollback purposes; rollback then requires restoring the pre-upgrade PostgreSQL backup instead of down-migrating.

## Known limits after the 2.0.19 merge

- The measurement above is for application schema 14. It does not cover migrations 900017–900020 (fork migrations, formerly numbered 17–20 on this branch).
- `scripts/b7/schema-compat.sh compat` proves only that the previous image runs `check`, reports `/health/ready`, and lists the root, with `jobs.run-workers=false`.
- Running the previous image against the forward schema is not safe for catalog bulk operations over 512 rows (SQLSTATE 54000), for completing fork-guarded uploads, or with workers on (event retention, upload and orphan cleanup).
- Rollback safety is therefore not verified. Step 8's upload round trip is expected to fail for fork-guarded sessions.

## Pending writes at the anchor

- Open upload sessions: 9.
- Completing sessions: 0.
- Stored upload parts: 11,859.
- Live VFS queue: NOT-RUN (no RC endpoint supplied).
- Dirty VFS cache: inventoried read-only, never deleted; contents remain in place.

## Quiesce, drain, backup, swap — order

1. Announce a maintenance window; do not start it from this plan.
2. Quiesce writers: stop new uploads and new mount writes; leave the service running.
3. Drain uploads: wait until open sessions reach zero, or record each remaining session with its ID and part count.
4. Capture the dirty VFS cache inventory read-only (paths, sizes, mtimes) and the open-upload inventory; never delete or flush either.
5. Back up PostgreSQL plus every active key version and the deployment configuration; verify the backup restores into a disposable database.
6. Stop the service and the mount cleanly.
7. Swap the TelDrive image to the anchor digest and the rclone binary to the anchor SHA-256; restore the effective configuration, including the actual `--vfs-write-back 2h`.
8. Start the service; verify `/health/ready`, one owned object read, and one owned upload round trip.
9. Replay or explicitly abandon each pending write recorded in step 4; record the outcome per session.
10. Keep the forward artifacts and this plan until the rollback is accepted or reverted.

## Conditions that require the anchor

- New schema state that the anchor cannot read.
- A failed forward acceptance that cannot be fixed inside the new candidate.
- A mount or upload regression that threatens existing bytes.
- An operator decision to abandon the B7 candidate.

## Boundary

Nothing in this procedure was executed. The quiesce, drain, backup, and swap steps are read-only plans until an operator starts them. No service was stopped, restarted, reconfigured, or replaced; no image, binary, mount, or schema was changed. Rollout and rollback execution require separate permission.
