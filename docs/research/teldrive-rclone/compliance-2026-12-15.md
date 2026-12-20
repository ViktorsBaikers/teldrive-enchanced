# Telegram compliance and session risk review (2026-12-15)

Scope: read-only review of Telegram API/Bot Platform constraints against TelDrive/rclone implementation. No production service, credential, session, or channel was changed.

## Implemented safeguards

- **Application credentials**: `telegram.app-id`/`app-hash` defaults remain only for local samples. Startup now logs a warning (`telegram.default_application_credentials`) when the built-in sample pair is used, and configuration docs/samples require registering an installation-specific application at <https://my.telegram.org>. Changing `api_id`/`api_hash` can invalidate existing sessions and needs a planned reauthorization window.
- **Part sizes**: Telegram's default document limit is 4000 parts of 512 KiB (~2 GiB; Premium 8000 parts ~4 GiB), per <https://core.telegram.org/api/files> and <https://core.telegram.org/api/config>. TelDrive rejects new upload session part sizes above `2000 MiB`; rclone clamps `chunk_size` to `1984 MiB` (3968 × 512 KiB), leaving headroom for off-by-one and dynamic server limits. Existing sessions are validated on reopen.
- **Flood-wait**: gotd `floodwait.SimpleWaiter` is bounded by `telegram.flood-wait-max-wait` (default `5m`, zero means operation-deadline bound) and `telegram.flood-wait-max-retries` (default `5`, zero means unlimited). Context cancellation still interrupts waits. Destructive requests keep their explicit bypass of retry/flood-wait, which must not be widened without review.
- **Rate limits**: `telegram.rate-limit`, `rate-interval`, `rate-burst` remain configurable. The limiter is per account inside one process; multi-instance deployments do not share a budget, so each instance must be budgeted as an independent client or run with one active instance per account. Production currently has `rate-limit=false`; enabling/tuning it is a separate production decision.
- **Upload/download concurrency**: `upload-threads` (1–32), `download-read-parallel` (1–32), and `download-read-buffers` (1–256) are bounded by validation. These are application-side limits, not a promise that Telegram will not issue `FLOOD_WAIT`; monitoring is required.

## Session and data-center handling

- The download client pool (`telegram.download-client-pool`) keeps one authenticated client per user/account and leases account load per download session. It does not currently mark pool connections as `MediaOnly` or enable PFS (`plaintext`/`tmp_sessions` policy).
- `PooledAPI` uses gotd `Pool`/`DC` for multi-connection RPCs. Telegram's DC guidance recommends file/media RPCs on separate media-only sessions and warns that parallel main-DC sessions beyond `tmp_sessions` can cause `AUTH_KEY_DUPLICATED` or invalidate auth keys; more than one temporary session requires PFS. Source: <https://core.telegram.org/api/datacenter>.
- **Decision**: do not enable media-only/PFS or raise pooled connections without an isolated live-Telegram test covering login, upload, download, bot selection, reconnect, and auth-key persistence. The existing defaults remain conservative; document the limitation for operators.
- Telegram file references expire; the implementation refreshes document locations and caches them for a bounded 4-hour TTL. A cache miss or refresh failure must surface as retryable content error, not silently reuse stale bytes.

## Accessibility and data-retention limits

- Telegram provides no availability guarantee for stored documents/channels. Upload completion verifies server hash/size and independent download/SHA-256 checks remain mandatory; keep an independent backup path for important media.
- Account inactivity can remove data; operators must keep sessions and account access healthy.
- The production missing-message incident (260 files in one channel block; 234 active) is not attributable to current TelDrive cleanup jobs: references remain in `file_parts` and sessions are `completed`. Recovery requires an external source or Telegram admin-log evidence; no destructive cleanup was run.

## Bot platform / Terms review

- Telegram Bot Platform Developer Terms §5.2(e) restrict using the Bot Platform for cloud storage sites/apps and external frontends; §5.2(f) restricts bypassing rate limits; §6.3 gives no data availability guarantee. Source: <https://telegram.org/tos/bot-developers>.
- The repository contains bot gateway/rotation functionality (`internal/botgateway`, bot tables, upload/download bot selection). Before enabling bot-backed storage in production, the operator must decide whether the deployment falls under the Bot Terms, keep official limits, and obtain legal/product approval if needed. This review is engineering risk documentation, not legal advice.
- API Terms require a registered `api_id` and compliance with security/privacy obligations: <https://core.telegram.org/api/terms>.

## Verification boundary

- No live Telegram credential/session/channel test was run for this document.
- No production configuration was changed. API IDs/hashes, tokens, passwords, and session data are not recorded in this repository.
