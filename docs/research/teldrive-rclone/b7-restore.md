# B7 restore report — production metadata into an isolated PostgreSQL 18 cluster

status: partial — RECV-01 verified on restored metadata only
production_change: none
publication: none
private_artifacts: retained until seal (receipts, second-generation dump)

RECV-01: PARTIAL
RECV-02: NOT-RUN (real-key recovery)
RECV-03: NOT-RUN (real Telegram backend restore)
RECV-04: NOT-RUN (production cutover)

This report records one operator-captured `pg_dumpall` of the production cluster,
replayed exactly once into a fresh disposable PostgreSQL 18 container, plus the
cluster-object, configuration-shape, catalog, and upload evidence read back from
that restored cluster. Production was observed read-only. No service was restarted,
no schema was changed, and no second TelDrive process was pointed at the
production database.

`RECV-01` is **partial**: the database, roles, grants, and extensions were restored
and verified, but the real production key set was never handed to the agent
(D-04). Real-key recovery therefore stays **NOT-RUN**, and this report does not
claim a full PASS for RECV-01.

## Source dump

| field | value |
| --- | --- |
| dump_sha256 | `b774d9dbb77aa80d18ed887ac9f16487eebb48293309ab3021ff5a2bdc79fac3` |
| dump_bytes | `143277874` |
| capture time | `2026-11-23 16:55:25 +0200` (file mtime) |
| captured by | operator, one read-only `pg_dumpall --no-role-passwords` |
| header version | `18.7` |
| private custody | 0700 parent directory, 0600 regular file, no symlink |

The dump was deleted after the PASS receipt and a verified second-generation dump:
`dump_deleted: true`, `dump_absent: true`, `deleted_at: 2026-11-23T14:58:01Z`.
No dump content, role password material, key value, or private path appears in
this report.

## Restore venue

| field | value |
| --- | --- |
| postgres_image | `postgres:18-alpine@sha256:b6972e1115a4ff8eba5d7f7d19184926d1e16d7d1136ae1e1a7ebf286da0f015` |
| postgres_image_id | `sha256:b6972e1115a4ff8eba5d7f7d19184926d1e16d7d1136ae1e1a7ebf286da0f015` |
| target_server_version | `18.7` |
| target preflight | fresh cluster asserted empty before replay |
| replay | `psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -f /dev/stdin`, no `--clean`, no transaction wrapper |
| production preflight | read-only `SELECT version(), current_database()` → `PostgreSQL 18.7 … 64-bit` |

Every resource was named `b7-<run>-*` on a private Docker network and removed by
the exit trap. The replay log contains zero `ERROR` or `FATAL` lines.

## Cluster objects restored

| object | value |
| --- | --- |
| database | `teldrive` |
| schema (resolved from `current_schema`) | `teldrive` |
| databases outside the system set | `1` |
| non-system roles | `1` |
| application role | `teldrive` |
| `app_role_rolsuper` | `true` |
| `app_role_rolcanlogin` | `true` |
| schema privileges for the application role | `USAGE true`, `CREATE true` |
| extension `pgcrypto` | installed |
| extension `pg_trgm` | installed |
| application migrations | `max(version_id) = 14` |
| River migrations | `main = 8`, `pro = 3` |

Role attributes are reported, never passwords. The dump was captured with
`--no-role-passwords`, so a faithful role-password/authentication restore is
**NOT-RUN**.

## Catalog and upload invariants

Restored-side only. No production count query was executed, so this report makes
no pre/post equality claim.

| invariant | count |
| --- | --- |
| active `files` | `57870` |
| `file_parts` | `541148` |
| orphan `file_parts` (no owning file) | `0` |
| `upload_sessions` in `open`/`completing` | `9` |
| `upload_parts` in `stored` | `11859` |
| orphan `upload_parts` (no owning session) | `0` |

Both orphan checks returned zero. No constraint violation, missing foreign key, or
broken sequence was observed during the replay.

## Configuration and key replica

The key material used for this check was **synthetic** (D-04). Only shape was
validated; no value was printed or stored in this report.

| check | result |
| --- | --- |
| `TELDRIVE_SECURITY_DATA_KEY` base64-decodes to 32 bytes | PASS |
| `TELDRIVE_SECURITY_SIGNING_KEY` length ≥ 32 | PASS |
| `TELDRIVE_ENCRYPTION_KEYS` matches `^1:[^,]+$` | PASS |
| `TELDRIVE_ENCRYPTION_ACTIVE_KEY_VERSION` = `1` | PASS |
| env file mode | `0600` |
| receipt mode | `0600` |

## Second-generation dump

| field | value |
| --- | --- |
| restored_dump_sha256 | `6ab178d9666f5d23bb6c0edf30efc981e1bdeaebb8df80aac5cfc9e68ea8d70c` |
| restored_dump_bytes | `143277988` |
| mode | `0600` |
| produced by | `pg_dumpall --no-role-passwords` inside the isolated container |

This dump is the artifact plans 08-02 and 08-03 consume. It reproduces the
production dump's size class and content shape.

**Known replay constraint:** because it was captured from a cluster whose bootstrap
superuser is `postgres`, it contains `CREATE ROLE postgres` and cannot be replayed
into a stock `postgres:18-alpine` cluster (which already has that role) without
handling the conflict. Plans 08-02 and 08-03 must either start the target with a
non-conflicting bootstrap superuser name or restore only the `teldrive` database
and its roles. This is a property of the harness venue, not of production data.

## Lifecycle guarantees verified

| guarantee | evidence |
| --- | --- |
| a rerun against a PASS receipt is refused | `--self-test` rerun case → `run-exists` |
| a held lock refuses the run | `--self-test` lock case → `run-exists` |
| interruption never writes a partial PASS | exit trap writes `outcome: FAIL`, `failure_reason`, `last_phase` |
| the production dump is deleted only after PASS and a verified second-generation dump | digest re-checked, `dump-deletion.json` marker, `test ! -e` passed |
| no production write, restart, or schema change | read-only preflight; disposable target only |

## Deviation and correction log

1. **Role-attribute parsing defect (fixed).** The first receipt concatenated
   `rolname`, `rolsuper`, and `rolcanlogin` in SQL; the `||` operator casts booleans
   to the text `true`/`false`, so the receipt recorded `app_role_rolsuper: false`
   and `app_role_rolcanlogin: false`. The query now selects separate columns. A
   derived replay of the verified second-generation dump (minus the harness's own
   `CREATE ROLE postgres` statements, whose digest is recorded as
   `103d488cc62329fcb31e2acbe903c3d2d882effcdb45ec3e89ac0b6b9c0588ea`) produced a
   corrected PASS receipt: `app_role_rolsuper: true`, `app_role_rolcanlogin: true`,
   identical invariant counts. Authoritative role evidence for the production
   receipt is also the restored dump's
   `ALTER ROLE teldrive WITH SUPERUSER … LOGIN …` line.
2. **Single replay of the production dump.** The operator allowed exactly one
   production replay. Task 3's end-to-end re-run therefore used the same single
   replay with the hardened script, not a second production replay. The asserted
   receipt is the hardened run.
3. **Fidelity is restored-side only.** No production count query was run, so no
   pre/post row equality is claimed.

## What remains NOT-RUN

| item | reason | closure |
| --- | --- | --- |
| Real-key recovery and decryption of a production encrypted object | the production key set was never given to the agent (D-04) | operator-run restore below |
| Role password/authentication restore | dump captured with `--no-role-passwords` | operator re-capture with credentials if required |
| Real Telegram backend reads after restore | channels are not connected in this phase | plan 08-02/08-03 scope |
| Production cutover, image/mount replacement, service restart | out of scope (D-12, D-18) | separate permission |

## Operator procedure for a later real-key restore (closes RECV-01)

1. Capture one read-only `pg_dumpall --no-role-passwords` into a 0700 directory with
   a 0600 file, exactly as here, and record its SHA-256 and size.
2. Start a disposable PostgreSQL 18 cluster from a digest-pinned image with a
   bootstrap superuser name that does not collide with the dump's roles.
3. Replay the dump with `psql -X -v ON_ERROR_STOP=1`; never `--clean`, never a
   transaction wrapper.
4. Re-create the deployment configuration with the **real** recovery set: every
   `encryption.keys` version and `security.data-key` (base64, 32 bytes), plus the
   signing key. Keep these values in 0600 files outside Git.
5. Start the TelDrive candidate with `jobs.run-workers=false` against the restored
   database and the filesystem Telegram backend, so no upload or purge runs.
6. Open one owned encrypted object through the API, read the full plaintext, and
   compare its independent SHA-256 with the pre-restore value.
7. Record PASS or FAIL with the object identity, byte count, both digests, and the
   server version. A FAIL keeps RECV-01 partial; it never becomes a PASS by
   substitution.
8. Delete the dump and key copies only after the verified restore, then re-capture
   a second-generation dump if later plans need one.

## Commands actually run

```bash
cd teldrive-enchanced
bash -n scripts/b7/lib.sh scripts/b7/restore-check.sh
./scripts/b7/restore-check.sh --self-test

# single production replay (private --out and --restored-dump-out paths omitted)
./scripts/b7/restore-check.sh \
  --dump <private-dump> \
  --out <private-run-dir> \
  --restored-dump-out <private-run-dir>/restored.sql \
  --production-postgres-container teldrive-db

jq -e '.outcome == "PASS" and .dump_deleted == true and .dump_absent == true
       and (.restored_dump_sha256 | length == 64)' <private-run-dir>/receipt.json
test ! -e <private-dump>
sha256sum <private-run-dir>/restored.sql

# corrected role evidence from the verified second-generation dump
./scripts/b7/restore-check.sh \
  --dump <private-derived-dump> \
  --out <private-role-evidence-dir> \
  --production-postgres-container teldrive-db
```

Receipt fields asserted: `outcome=PASS`, `pgcrypto=true`, `pg_trgm=true`,
`orphan_file_parts=0`, `orphan_upload_parts=0`, `config_replica=valid`,
`restored_dump_sha256` 64 hex characters, `dump_deleted=true`, `dump_absent=true`.
