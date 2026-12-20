# B7 encrypted-object restore report — synthetic-key canary

status: partial — RECV-01 encrypted-object scenario PASS for a synthetic canary
production_change: none
publication: none
candidate: `teldrive-enchanced:final-1`
server_image_digest: `sha256:379ccdf1091019db567ddc7a94dfb1c8da3ded41cf58633ab3820e3febbbbfd0`
postgres_image: `postgres:18-alpine@sha256:b6972e1115a4ff8eba5d7f7d19184926d1e16d7d1136ae1e1a7ebf286da0f015`

RECV-01: PARTIAL — synthetic-key encrypted round trip PASS; real-key recovery NOT-RUN
production encrypted object: NOT-RUN

This report records an encrypted object created through the real TelDrive HTTP API,
snapshotted as a database dump plus the filesystem Telegram payload, restored into
fresh disposable instances, and re-downloaded under the same synthetic key set. A
wrong-key control proves the restored ciphertext depends on the restored key set.

The evidence is **not** a production key recovery. No production key, payload,
channel, database, or mount was used (D-02, D-04, D-05). The real production key
set was never handed to the agent, so a production encrypted object remains
**NOT-RUN** (D-19).

## Venue and identity

| field | value |
| --- | --- |
| server image | `teldrive-enchanced:final-1` |
| server image digest | `sha256:379ccdf1091019db567ddc7a94dfb1c8da3ded41cf58633ab3820e3febbbbfd0` |
| PostgreSQL image | `postgres:18-alpine@sha256:b6972e1115a4ff8eba5d7f7d19184926d1e16d7d1136ae1e1a7ebf286da0f015` |
| restored database | `teldrive` |
| resolved schema | `teldrive` |
| application role | `teldrive` |
| application role superuser | `true` |
| non-superuser login proof | `false` — the restored role is a superuser, so this run does not prove a least-privilege login |
| Telegram backend | filesystem emulator (`internal/localtelegram`) |
| workers | disabled (`TELDRIVE_JOBS_RUN_WORKERS=false`) |
| key set | synthetic only, version `1`, generated for this run |

The restore cluster bootstraps a superuser **not** named `postgres`, because the
second-generation dump contains `CREATE ROLE postgres`. The dump was not edited.
The application connects afterwards as the restored application role.

## Canary object

Created through the documented upload contract: `POST /v1/uploads` with
`encryption: true`, `preferredPartSize` 16 MiB, two `PUT /v1/uploads/{id}/parts/{n}`
calls, and `POST /v1/uploads/{id}/complete`. The download used
`GET /v1/files/{id}/content`.

| field | value |
| --- | --- |
| name | `b7-canary.bin` |
| plaintext size | `33554432` bytes (32 MiB) |
| part count | `2` |
| negotiated part size | `16777216` bytes (16 MiB) |
| `files.encryption` | `true` |
| `files.encryption_key_version` | `1` |
| every part has a salt | `true` |
| stored documents carrying the magic header | `2` |

## Size and ciphertext evidence

| part | plain_size | stored_size | salt present |
| --- | --- | --- | --- |
| 1 | `16777216` | `16781346` | `true` |
| 2 | `16777216` | `16781346` | `true` |

`stored_size` exceeds `plain_size` for both parts, as required by the
`contentcrypto` envelope (magic + nonce + 64 KiB secretbox blocks). Each stored
document begins with the `TELDRIVE\x00\x00` magic header (10 bytes,
`54454c44524956450000`). The plaintext source is not present in the restored
payload root; only the encrypted documents and the emulator state are copied.

## Hash comparison

| stage | SHA-256 |
| --- | --- |
| independent plaintext source | `ea62356aae9d8bb1dee72f814a50886270683e99fa1c57c7daa3f619e442d99b` |
| create-phase download | `ea62356aae9d8bb1dee72f814a50886270683e99fa1c57c7daa3f619e442d99b` |
| restored download | `ea62356aae9d8bb1dee72f814a50886270683e99fa1c57c7daa3f619e442d99b` |
| download after wrong-key restart | not produced — request rejected |

The database snapshot content digest and the deterministic payload-root listing
digest matched between the create phase and the restore phase.

## Negative control

Inside the restore run, the restored instance was restarted with
`TELDRIVE_ENCRYPTION_KEYS` containing only version `2` and
`TELDRIVE_ENCRYPTION_ACTIVE_KEY_VERSION=2`, then the same file content was
requested.

| check | result |
| --- | --- |
| wrong-key HTTP status | `500` |
| wrong-key error code | `internal_error` |
| correct-key rerun status | `200` |
| correct-key rerun SHA-256 | `ea62356aae9d8bb1dee72f814a50886270683e99fa1c57c7daa3f619e442d99b` |
| `negative_control_status` recorded in the restore receipt | `500` |

The wrong key cannot decrypt the restored ciphertext; the original version-1 key
set can. The result is bound to the restored key set, not to any production
secret.

## What is proven and what is not

| claim | status |
| --- | --- |
| Encrypted object created through the real API | PASS |
| Ciphertext stored in the filesystem Telegram payload | PASS |
| Database plus payload restored into fresh instances | PASS |
| Restored download matches the independent source SHA-256 | PASS |
| Restored payload depends on the restored key set | PASS — wrong-key control rejected |
| Production encrypted object recovered with real keys | NOT-RUN |
| Real production key set validated | NOT-RUN |
| Non-superuser database login | NOT-RUN — restored application role is a superuser |
| Real Telegram backend restore | NOT-RUN — filesystem emulator only |

**Why production is NOT-RUN:** the real production key set was not provided to the
agent (D-04), and the real Telegram payload is not recoverable from a database
dump. A synthetic canary cannot stand in for production key recovery.

## Operator procedure for a later real-key proof

This procedure is **not executed** in this phase. It closes the NOT-RUN only when
run by the operator with the real recovery set.

1. Restore the cluster into a fresh disposable PostgreSQL 18 instance using the
   recovery dump. Bootstrap a superuser whose name does not collide with roles in
   the dump. Replay with `ON_ERROR_STOP=1`, no `--clean`, no transaction wrapper.
2. Restore **all** `encryption.keys` versions and `encryption.active-key-version`
   from the recovery configuration, plus `security.data-key` and
   `security.signing-key`, into a 0600 env file. Never place a key value on a
   command line.
3. Restore the payload: either the filesystem Telegram root (`documents/` plus
   `state.json`) or point the service at the real Telegram backend. A database-only
   restore is not sufficient.
4. Start the candidate with `TELDRIVE_JOBS_RUN_WORKERS=false` against the restored
   database. Do not start a second instance against the production database.
5. Download one owned encrypted object with
   `GET /v1/files/{fileId}/content` and compare its full SHA-256 against an
   independent source copy. Record the file identity in the private receipt only.
6. Repeat the wrong-key control with a key set that excludes the object's
   `encryption_key_version`; require a non-2xx status. Then rerun with the full
   restored key set and require the same SHA-256.
7. Publish only sanitized status, digests, and commands. Never publish the file ID,
   private paths, key values, API key, or session data.

## Rerun commands for the synthetic canary

```bash
cd teldrive-enchanced
bash -n scripts/b7/lib.sh scripts/b7/encrypted-restore-check.sh
./scripts/b7/encrypted-restore-check.sh --self-test

# create phase (private dump path and output directory come from the environment)
./scripts/b7/encrypted-restore-check.sh \
  --mode create \
  --restored-dump "$B7_RESTORED_DUMP" \
  --image teldrive-enchanced:final-1 \
  --out "$B7_PRIVATE/canary-create-<UTC>"

# restore phase, including the wrong-key control
./scripts/b7/encrypted-restore-check.sh \
  --mode restore \
  --from-receipt "$B7_PRIVATE/canary-create-<UTC>/receipt.json" \
  --out "$B7_PRIVATE/canary-restore-<UTC>"

jq -e '.outcome == "PASS" and .restore_sha256_match == true
       and .ciphertext_header == true and .negative_control_status >= 400' \
  "$B7_PRIVATE/canary-restore-<UTC>/receipt.json"
```

Private receipts and the synthetic env files stay 0600 under the 0700 private root
until seal. The synthetic dump, payload copy, and key files are disposable.

## Evidence custody

| artifact | custody |
| --- | --- |
| create receipt | private, 0600 |
| restore receipt | private, 0600 |
| synthetic key env files | private, 0600 |
| database snapshot and payload copy | private, 0700 directory, 0600 files |
| this report | public, sanitized — no file ID, private path, key value, or API key |
