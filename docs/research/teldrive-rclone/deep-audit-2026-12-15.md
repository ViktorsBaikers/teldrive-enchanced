# Глубокий аудит и утверждённый план TelDrive + rclone

Дата аудита: 2026-12-14/15. Статус: план утверждён пользователем 2026-12-15; начинается этап 0. Во время аудита файлы сервисов, production DB/cache/mount и работающие сервисы не изменялись. Проверены исходники обоих репозиториев, read-only логи/состояние production и официальные первоисточники. Численные цели производительности будут зафиксированы после baseline.

## 1. Границы и согласованные решения

- Источник истины — локальный `HEAD`: `teldrive-enchanced` `75e57d8`, `rclone-enchanced` `e3616a761`. Production сейчас работает на других ревизиях.
- Production не останавливать и не перезапускать без отдельного явного разрешения на конкретный шаг; схему production DB не менять без разрешения.
- Все эксперименты — на изолированном стенде: отдельные PostgreSQL и cache, без production-каналов; cache ≤50 GiB; baseline-прогон ≤180 с и ≤8 GiB тестового трафика. Расширение — только с отдельного approve.
- Сначала read-only аудит и baseline, затем вертикальные срезы с проверками. Без big-bang rewrite.
- Сохранять существующие данные и контракты; разрешены неломающие миграции. Ломающие изменения API/DB/формата — только с миграцией и отдельным sign-off.
- Минимизировать дрейф от upstream: кастомный код держать в изолированных пакетах/файлах, без массового реформата upstream-кода.
- Telegram: консервативные документированные дефолты; лимиты и concurrency остаются конфигурируемыми. Недокументированные/рискованные приёмы — только после письменного разбора пользы, последствий и риска потери доступа и явного approve. Отсутствие блокировок не гарантируется.
- Зависимости менять только при конкретной причине (CVE, измеренное узкое место, мёртвый код); перед изменением API сверять официальную документацию/Context7.
- Не трогать транскодирование и медиатеку. Тестовые данные — только одноразовые, с независимым SHA-256. Dirty VFS cache и глобальный page cache не удалять.

## 2. Снимок production на момент аудита

- TelDrive: образ `ghcr.io/tgdrive/teldrive:2.0.12`, ревизия `876f5a22…` (предок локального `HEAD`), production DB на миграции `000014`; в локальном `HEAD` есть неприменённые `000015`–`000017`.
- rclone: строка версии `v1.75.4-homecloud.2`, метаданные сборки `v1.75.5-0.20261020134438-4539ab2ae0bb+dirty`. Локальный `HEAD` — `e3616a761`; поздние исправления форка в production-бинарь не входят.
- Mount: `vfs-cache-mode full`, `vfs-write-back 2h` (проект требует `24h`), cache max-size `250G`, min-free-space `100G`, `vfs-read-chunk-size 4M`, `vfs-read-chunk-streams 4`, `vfs-read-ahead 128M`, `buffer-size 16M`, `dir-cache-time 1000h`, `poll-interval 1m`, `no-checksum`, `no-modtime`, `timeout 1m`.
- Effective TelDrive config (без вывода секретов): `telegram.rate-limit=false`, `upload-threads=8`, `download-bots=32`, `download-client-pool=true`, `download-read-buffers=32`, `download-read-parallel=4`, `cache.memory=256MB`, `cache.disk` не задан, `jobs.run-workers=true`, `logging` — `text`/`info`, `events.retention` не задан. `telegram.app-id`/`app-hash` совпадают со встроенными дефолтами.
- Прошлые B0–B7: B0 — headless direct-play tier без реального Plex; B5 — idle single-profile, `vfs-read-chunk-streams 4→1` рекомендован, но не внедрён, read-ahead 16M и upload concurrency 4 — NOT-RUN; PERF-02 (4 Plex + upload/download) — NOT-RUN; B7 — PARTIAL, race/Windows/часть проверок NOT-RUN.

## 3. Причины production error storm

### 3.1. Пропавший блок Telegram-сообщений → truncated HTTP 206 → VFS `unexpected EOF` (HIGH)

- В production отсутствует непрерывный блок сообщений одного канала: 260 файлов (234 активных, 26 в trash), созданных 2026-10-20…2026-11-03. Идентификаторы канала, пользователя, файлов и сообщений в документ не переносятся.
- За 48 ч в journal rclone: 5166 error-строк, 4988 `unexpected EOF` по 48 уникальным путям; 47 из 48 путей относятся к этому блоку, один — outlier старого файла. В усечённом окне Docker-логов TelDrive: 8303 `api.stream_failed` по 12 file IDs; все 12 — из блока; 94 WARN `status=401`; 250 canceled `TouchAPIKey` statements в PostgreSQL.
- Ссылки в `file_parts`/`upload_parts` на месте, `upload_sessions` завершены (`completed`), текущие orphan/upload/purge cleanup-пути такие сообщения не выбирают. Вероятная причина — внешнее/массовое удаление сообщений на стороне Telegram или старым инструментом; точный актор и время не доказаны, старые логи контейнера уже ротированы.
- Механизм: `gotdDownloadSession.OpenRange` запускает `documentLocation` в goroutine и возвращает reader; `streamFile` пишет `206` и `Content-Length` до `io.CopyN` (`internal/api/raw.go`, production `raw.go:155-169`, local `raw.go:127-176`). Отсутствие сообщения (`ErrMessageNotFound`, `internal/telegramstore/gotd.go:955-975`) обнаруживается уже после отправки заголовков → тело короче `Content-Length` → rclone получает `io.ErrUnexpectedEOF` (`fs/chunkedreader/parallel.go`, `vfs/vfscache/downloaders/downloaders.go:639-642`) → VFS downloader до 10 раз немедленно перезапускает загрузку без backoff (`downloaders.go:30,172-205,412-447`).
- Независимых локальных оригиналов не найдено; VFS cache не является независимой копией. Для 234 активных файлов нужен внешний источник/бэкап или Telegram admin log; без источника восстановление невозможно.

### 3.2. Ложные `401` от rclone = отменённые запросы, не плохой API key (HIGH)

- API key активен (`expires_at`/`revoked_at` пусты); rclone в journal не фиксирует 401 API error — он отменяет потоки при сканировании/seek/teardown.
- `TouchAPIKey` делает синхронный `UPDATE api_keys SET last_used_at=now()` на каждой API-key операции; параллельные range-запросы конкурируют за строку. За 48 ч PostgreSQL зафиксировал 250 `canceling statement due to user request` именно на `TouchAPIKey`.
- В production `rolesForUser` (`internal/authn/service.go:723-727`) превращает любую ошибку `GetUser`, включая `context.Canceled`, в `ErrInvalidCredential`; `support.go` теряет причину отмены и отвечает `401`. В локальном `HEAD` добавлена ранняя проверка `ctx.Err()` (`support.go:121-130`), но маппинг ошибок в `rolesForUser` всё ещё требует исправления.

### 3.3. Timeout mismatch на медленных Telegram-чанках (MEDIUM)

- 133 `parallel chunked reader: failed to open stream … timeout awaiting response headers` и 6 `i/o timeout` по 5 старым файлам.
- rclone `--timeout 1m` задаёт `ResponseHeaderTimeout=1m` (`fs/fshttp/http.go:238`), а сервер делает до 3 попыток Telegram-range по 30 с каждая (`internal/telegramstore/gotd.go:30-31,499-535`). Две медленные попытки уже превышают 60 с; заголовки TelDrive не flush до первых байт тела. Это не потеря данных, но причина таймаутов и шума.

### 3.4. Прочее

- 404 для trashed/stale VFS entries — отдельная проблема инвалидации, не причина EOF-шторма.
- В production `telegram.rate-limit=false`, поэтому дефолтный потолок ~20 RPC/s (50 ms/burst 10) в нём не действует; это надо учитывать в risk review при включении/тюнинге.

## 4. Дополнительные находки аудита

### 4.1. TelDrive: корректность и данные (P0/P1)

- **Folder-size rollup**: `folder_size_rollup` обновляет все изменившиеся папки одним запросом (`db/queries/files.sql:781-808`, `internal/jobs/folder_size_rollup.go:56-63`). Триггер `emit_file_event` (`db/migrations/000016_ordered_events.sql:559-602`) отклоняет >512 событий в транзакции (`000016:305-351`). При >512 папках весь rollup откатывается навсегда; rollup также создаёт лишние folder events и не инвалидирует cache (`catalog.Get` использует expiration 0, `internal/catalog/service.go:112-126`).
- **Bulk move**: `catalog.bulkMove` не ставит `SET LOCAL teldrive.event_bulk='on'` (`internal/catalog/bulk.go:137-144`), в отличие от `BulkTrash`/`publishCopy`; move/replace >512 строк падает по event cap.
- **events.retention**: поля нет в `config.Events` (`internal/config/config.go:92-103`), хотя sample/docs обещают `168h`; loader молча игнорирует неизвестные ключи (`internal/config/loader.go:115-147`). Фактический default cleanup — `48h` (`internal/jobs/runtime.go:41-44,252-268`), существующее periodic-job args не обновляются при старте.
- **Legacy SSE**: legacy stream валидирует доступ один раз (`internal/api/raw_events.go:80-199`) и не перепроверяет expiry ticket/revocation/credential deadline; ordered path уже делает 30-секундный authority deadline (`raw_events.go:213-220`).
- **Ordered events**: singleton-row `FOR UPDATE` (`db/migrations/000016_ordered_events.sql:29-35,155-188`) сериализует всех event-писателей; per-row триггеры `append_user_event` (`:305-351`) добавляют задержку и 500 при lock timeout. Нужны батчинг, снижение нагрузки триггеров и корректный retryable mapping.
- **Cleanup scans**: purge/trash и upload-session cleanup фильтруют по статусу/`created_at` без подходящих partial-индексов (`db/queries/jobs.sql:1-45`, `db/queries/uploads.sql:412-429`); `DeleteUserEventsBefore` без `SKIP LOCKED` (`db/queries/events.sql:44-52`).
- **Channel rollover**: `channels.ResolveMany` держит pooled connection и advisory lock во время Telegram `creator.Create` (`internal/channels/service.go:140-246`); генерация канала может блокировать uploads и исчерпывать pool.
- **Missing message mapping**: `ErrMessageNotFound`/`ErrDocumentNotFound` не маппятся в `mapServiceError` (`internal/api/support.go:57-118`) → HTTP 500 и лог-спам на каждый Plex retry.
- **CSRF**: `isSameOriginBrowserRequest` принимает `same-site` (`internal/app/browser_security.go:312-321`); unsafe cookie-запросы с compromised sibling-домена возможны. Нужно `same-origin`/exact Origin.
- **Flood-wait**: `floodwait.NewSimpleWaiter()` (`internal/telegramstore/factory.go:126-127`) без лимитов max wait/retries; inline sleep ограничен только context. Rate-limiter maps process-local (`factory.go:68-72,264-283`) — при multi-instance каждый процесс имеет свой бюджет.
- **Auth hot path**: каждый API-key range делает lookup key + `TouchAPIKey` UPDATE + `GetUser`/roles (`internal/authn/service.go:645-663,882-895`); нет reason-логов auth-ошибок и метрик.
- **Observability**: нет Prometheus/метрик p95/error/cache/SSE/queue; логи не классифицируют missing message/auth cancel/floodwait; sample config отстаёт от схемы (`cache.disk`, `jobs.run-workers`, `security.public-file-content`, `uploads.encryption-required`, `logging.log-file`, `telegram.client-logging`, `ntp*`).
- **Minor**: `ListPeriodicJobs`/catalog не проверяют periodic admin; `database.Open` не задаёт `PingTimeout`/statement/lock timeouts; `UpsertDiscoveredChannels` глобальный `NOT EXISTS`; purge mark не bump'ит generation у части путей (уточнить контракт).

### 4.2. rclone: корректность и производительность (P0/P1)

- **`Object.Open` не проверяет `206`/`Content-Range`**: возвращает body после `rest.Call` (`backend/teldrive/teldrive.go:1314-1333`). Ответ `200` на ranged-запрос или неверный range может записать неверные байты в VFS cache как валидные. Нужно требовать `206`, парсить start/end/total, проверять `Content-Length`, обрабатывать `416`.
- **Sequential upload retry сломан для не-seekable**: `uploadMultipart` передаёт `io.LimitReader` (`upload.go:526`), а retry требует `io.Seeker` (`upload.go:579-582`). `LimitReader` не реализует `Seeker`; тест использует `strings.NewReader` и не ловит production-путь. Нужен replayable/spooled reader и тест с `LimitReader`.
- **Двойное чтение при завершении upload**: `verifyAdmissionUploadSource`/`verifyLocalSource` заново открывают и хешируют весь локальный источник (`upload.go:663-668,697-785`). Для VFS writeback это второй полный disk read + BLAKE3.
- **VFS metadata fsync на каждый WriteAt**: `item._save` делает temp+Sync+rename (`vfs/vfscache/item.go:244-276`), `_finishWrite` вызывает `_save` на каждом write (`item.go:1128-1180,2376-2422`). Тысячи fsync для больших файлов.
- **SSE 401 terminal + dir-cache 1000h**: 401/403 навсегда отключает change notify (`backend/teldrive/sse.go:52-88,197-222`); fallback на polling отсутствует, stale directory может жить до 1000h. `poll-interval` только передаёт интервал в SSE, не включает fallback poll.
- **Namespace fence**: `ErrNamespaceChanged` возвращается вызывающим `FindDir`/`PutAtEpoch` (`lib/dircache/dircache.go:315-380`) и путём VFS (`vfs/dir.go:59-66,434-458,658-705`); конкурентные события могут давать спорадические ошибки stat/list без bounded retry.
- **Quarantine**: `QuarantineHeldCache` (`quarantine.go:118`) не подключён к CLI/RC; held writeback может остаться dirty без автоматического retry до reopen/restart.
- **Upload overhead**: каждый upload с существующим parent сканирует open sessions (`upload.go:181,246-290`); guarded upload (default off) делает GET-пробы на каждый part и обход родителей; `objectChunkWriter.Abort` — no-op (`upload.go:139-141`).
- **Fork divergence**: 93 изменённых файла после `v1.76.0`, включая ядро `fs/operations`, `fs/sync`, `fs/march`, `fs/chunkedreader/parallel.go`, `vfs/vfscache`, `lib/dircache`, `backend/local`; высокий риск конфликтов с upstream и регрессий вне TelDrive. Нет бенчмарков backend/VFS/chunkedreader; Windows-проверки NOT-RUN.
- **Mount flags**: `no-modtime` возвращает directory time и no-op `SetModTime` (`vfs/file.go:369-388,447-451`) — потенциально вредно для Plex; `vfs-fast-fingerprint` фактически инертен (backend не выставляет SlowModTime/SlowHash); `no-checksum` не отключает серверный manifest hash, но независимый SHA-256 всё равно обязателен; cache quota — мягкая, open/dirty files не эвиктятся; `vfs-write-back 2h` не совпадает с требуемыми 24h.
- **Rate/concurrency**: production `rate-limit=false`; при включении дефолт 50ms/burst 10 даёт ~20 RPC/s на аккаунт; `upload-threads=8` × 4 параллельных chunk писателя создают до 32 upload workers/connections на файл; upload part создаёт новый client/pool и вызывает `ChannelsGetChannels` на часть.

### 4.3. Производительность TelDrive

- **Per-part/per-open scrypt**: `contentcrypto` использует scrypt `N=16384,r=8,p=1` (`internal/contentcrypto/cipher.go:92-105`); `openPartReader` создаёт новый `Cipher` на каждый part open (`internal/transfer/download.go:407-434`), `ReadAt` переоткрывает reader на каждый вызов (`download.go:288-325`); encrypted seek при offset>0 сначала читает header-range (`cipher.go:297-330`). Нужен bounded cache производного ключа по `(key, salt)` и header/nonce; формат ciphertext не менять. Также `newDecrypterSeek` перезаписывает header reader без закрытия (`cipher.go:297-330,439-449`) — leak.
- **Download session churn**: при `download-client-pool=false` (default) каждая download-сессия поднимает нового gotd-клиента, расшифровывает session, делает TCP/MTProto connect и `Auth.Status` (`factory.go:374-447`, `gotd.go:251-288`). Production pool включён, но defaults отстают; cache origin `OpenRange` вызывает `openOrigin` на каждый miss и создаёт новую download-сессию (`download_cache.go:75-89`) — нужно переиспользовать сессию на cache object/request.
- **Rate limit ceiling (при включённом limiter)**: один limiter на аккаунт, 512 KiB upload / 1 MiB download chunk (`gotd.go:25-26,108-111,488-494`); steady-state ~10 MiB/s upload, ~20 MiB/s download до metadata/auth, а 4 Plex-потока делят его с upload при `download-bots=0` (в production боты=32, но дефолт плохой).
- **SQL overhead на range**: каждый API-key запрос делает `GetActiveAPIKeyByHash`, `TouchAPIKey` UPDATE, `GetUser`/roles, затем `ResolveAccess` и повторный `Catalog.Get` в downloader (`security.go:150-167`, `authn/service.go:645-663,882-895`, `handler_access.go:487-495`, `download_cache.go:15-19`). Нужно объединить lookup/roles, throttle/batch `last_used_at` без ослабления revocation, передавать уже разрешённый файл внутри запроса.
- **Upload DB locks/queries**: handler дважды резолвит owner; `UploadPart` вызывает `catalog.Get` и `GetPart`, который снова вызывает `Get`; lifecycle Reserve/Observe/StorePart — отдельные транзакции и общий owner advisory lock (`handler_core.go:551-562`, `transfer/upload.go:145-158`, `uploads/service.go:412-482,501-805`). Для 512 MiB частей это малозаметно, но для мелких файлов и конкурентных upload — лишняя латентность.
- **Lost-ack retry**: rclone пересылает весь part, сервер читает и хеширует весь body на replay (`upload.go:578-630`, `transfer/upload.go:315-372`); 5-секундный cleanup budget общий на Observe/StorePart/компенсацию (`transfer/upload.go:240-265,514-522`).
- **Legacy part sizes**: `resolveMissingPartSizes` последовательно ходит в Telegram Metadata по всем отсутствующим партам до выдачи любого range (`download.go:94-131,161-197`), даже для маленького запроса.
- **Cache/memory**: `downloadCacheVersion` не включает encryption/key version/parts layout напрямую (`download_cache.go:62-63`); `MemoryCache.Set` синхронно вызывает `Wait()` (`internal/cache/cache.go:59-68`); Ristretto `Set` может не попасть в cache, возврат игнорируется (`cache.go:66-69`) — допустимо для metadata, но нужно проверять.

### 4.4. Telegram compliance и зависимости

- **Свой api_id/api_hash**: production config совпадает со встроенными дефолтами. Официальные API Terms требуют собственный `api_id`; общие/sample ID ограничены и мониторятся. Переход на собственный `api_id`/`api_hash` потребует переавторизации Telegram-сессий — отдельный этап с бэкапом и окном.
- **Part size**: Telegram — 512 KiB part, `upload_max_fileparts_default=4000`, Premium `8000` → ~2 GiB non-Premium / ~4 GiB Premium. TelDrive ставит 512 KiB явно (`gotd.go:23-26,108-111`) и не имеет серверного лимита part size (`uploads/service.go:1823-1846`); rclone clamp `2000 MiB` = ровно 4000×512 KiB без запаса (`teldrive.go:54-67,375-383`). Нужно enforce/document max part size и запас в rclone clamp, учитывать динамический appConfig/Premium.
- **Sessions**: официальная документация DC советует media/file RPC через отдельные media-only сессии; параллельные main-DC сессии сверх `tmp_sessions` (default 1) дают `AUTH_KEY_DUPLICATED` и инвалидируют auth key; при `tmp_sessions>1` нужен PFS. Локальный `PooledAPI` использует `client.Pool`/`client.DC` (`factory.go:238-256`) без явного media-only/PFS — проверить на изолированном стенде до масштабирования concurrency.
- **Bot Platform ToS**: §5.2(e) запрещает использовать Bot Platform + external frontends для cloud storage sites; §5.2(f) запрещает обход rate limits. Нужно проверить фактическую архитектуру bot gateway/rotation и принять решение с письменным risk review.
- **Flood-wait**: `SimpleWaiter` без лимитов; перейти на scheduler/waiter с настраиваемыми maxWait/maxRetries и отменой, сохранив bypass destructive RPC (сейчас `ChannelsDeleteMessagesRequest`/`ChannelsDeleteChannelRequest` обходят retry/floodwait, `retry.go:36-50`), но покрыть тестами.
- **Toolchain/уязвимости**: Go 1.27.4 (хост и Docker) затронут `GO-2026-7051`/`GO-2026-7052` → обновить до 1.27.5 или 1.26.12; `x/net 0.62.0` → ≥0.64.0; `chi 5.4.0` → 5.5.0 (`GO-2026-6824`); `pkg/sftp 1.13.11` → 1.13.13 (`GO-2026-7077`); `x/crypto` openpgp advisory module-level, не импортируется; otel graph-only advisory.
- **Outdated/риски**: gotd/td 0.162 (latest 0.180), gotd/contrib 0.25 (0.26), pgx 5.11 (5.13), River 0.48 (0.51.2); RiverPro и varc на pseudo-версиях без тегов; у RiverPro нет LICENSE/README в метаданных. Обновления — отдельными срезами с тестами, не слепо.
- **pgx**: `PingTimeout=0` по умолчанию (нет отдельного таймаута liveness-ping), pool создаётся без установления соединений; локальные настройки pool = max 25, min 2, idle 5m, lifetime 30m, health 30s.
- **Crypto**: scrypt `N=2^14,r=8,p=1` ниже текущей OWASP-рекомендации (для `N=2^14` нужен p=5 или N=2^17/p=1); существующий ciphertext-формат должен остаться совместимым — новые параметры только в версионированном формате; ключи должны быть высокоэнтропийными.
- **varc disk cache**: read-only sparse cache, нет multi-process locking, возможен plaintext decrypted cache; в TelDrive disk cache сейчас выключен; учитывать при включении.
- **Уровни логирования/метрик**: добавить reason-классификацию (`missing_message`, `auth_canceled`, `range_invalid`, `floodwait`, `vfs_source_truncated`), агрегацию по file/part, без секретов; опциональные Prometheus counters/histograms для p95/errors/cache/SSE/queue/limiter.

## 5. Разница с прошлыми исследованиями

- Прошлый `audit.md` не обнаружил `unexpected EOF` и `Telegram message not found` в короткой выборке; текущий production-шторм вызван отсутствующим блоком Telegram-сообщений и обнаружен впервые.
- B0/B5 использовали чистые VFS cache/синтетические/заимствованные idle-нагрузки; dirty cache и реальная 4-потоковая Plex-нагрузка не проверялись.
- B5 рекомендовал `vfs-read-chunk-streams 1` (4→1) для снижения origin-запросов, но решение не внедрено; `read-ahead 16M` и `upload concurrency 4` — NOT-RUN.
- Production сейчас на более старых ревизиях, чем B7-кандидат/local HEAD; DB на `000014`.
- Статусы `REQUIREMENTS.md`/`ROADMAP.md` местами расходятся с фактическими NOT-RUN/PARTIAL; документы нужно обновить после этапов.

## 6. Утверждённый план

### Этап 0 — Изоляция и доказательства
1. Сохранить dossier и план в `docs/research/teldrive-rclone/` (этот документ).
2. Проверить тулчейн (Go через mise, bun, Docker; `just`/nix на хосте отсутствуют — использовать прямые команды/скрипты), подготовить изолированный стенд: отдельные PostgreSQL/cache, без production-каналов; лимиты cache ≤50 GiB, baseline ≤180 c/≤8 GiB на прогон.
3. Собрать артефакты TelDrive и rclone из local HEAD (UI/embed и бинарь), зафиксировать ревизии, checksum, effective config без секретов.
4. Воспроизвести P0-баги на стенде: missing message → truncated 206; canceled auth → 401; VFS retry storm; отсутствие проверки 206/Content-Range; timeout mismatch; снять baseline с количеством попыток (Plex start/seek p95, upload/download, RPC rate/limiter wait, errors, cache).
5. Read-only отчёт по 260 файлам блока, production-миграциям `000014` и доступным бэкапам; не выполнять destructive cleanup. Для живого Telegram admin log нужен доступ владельца.

### Этап 1 — P0: целостность и корректность
6. **Content stream/range/timeout/upload retry**: preflight telegram message до `206`/`Content-Length`; маппинг `ErrMessageNotFound`/`ErrDocumentNotFound` в 404/410 (не 500) с агрегацией логов; rclone валидация `206`/`Content-Range`/`Content-Length`/`416`; разделение source vs cache ошибок; немедленная передача fatal waiter-ам; проверка порога до нового downloader; bounded backoff; синхронизация timeout сервера/клиента; replayable read для sequential upload.
7. **Auth/401**: сохранять причину `GetUser`/`context.Canceled`; проверять `ctx.Err()` до ответа; throttle/batch `TouchAPIKey` без ослабления revocation; объединить key/role lookup; reason-логи 401 без секретов.
8. **VFS/SSE/cache**: восстановление SSE после 401/403 или fallback polling; bounded retry на namespace invalidation; подключить quarantine recovery или удалить мёртвую поверхность; debounce/checkpoint metadata fsync в `WriteAt` с сохранением durability; проверить cache-hit поведение.
9. **DB/events/security**: rollup батчами/no-event/cache invalidation; bulk lane в `bulkMove`; `events.retention` (default 168h) + отклонение неизвестных ключей + sample/docs parity; partial indexes cleanup; освобождение DB advisory lock до Telegram RPC; revalidation legacy SSE; CSRF только `same-origin`; ownership guard для orphan cleanup; `SKIP LOCKED`/однопоточный retention; pgx `PingTimeout`/statement/lock timeouts.
10. **Повреждённые файлы**: read-only диагностика, карантин/метка, список для восстановления; восстановление только из независимого источника после сверки SHA-256; без автоудаления и destructive cleanup.

### Этап 2 — Производительность (после P0, только по замерам)
11. Telegram RPC/сессии: измерить RPC/лимитер/floodwait; использовать конфигурируемые лимиты и существующие боты/pool; не обходить лимиты; warm download/upload pool и reuse сессии на cache object; избегать создания pool на часть; кеш channel access hash; ограничить concurrency относительно бюджета аккаунта.
12. Крипто/чтение: bounded cache производного ключа по `(key identity, salt)`, кеш header/nonce, устранить повторный scrypt в `ReadAt` и лишний header RTT; закрыть leak header reader; microbench до/после; ciphertext-формат не менять.
13. Upload/DB: оценить и безопасно убрать двойное чтение `verifyLocalSource`; дедупликация owner/session reads; только после тестов оценивать параллельный known-size `uploadMultipart`; cache version включает encryption/parts; убрать sync `Ristretto.Wait` при безопасной семантике; cleanup budget разделить при необходимости.
14. Mount flags: на изолированной нагрузке 4 чтения + upload + download проверить `streams 4→1`, `read-ahead 128M→16M/0`, chunk size, buffer; пересмотреть `no-modtime`/`no-checksum`/`vfs-fast-fingerprint`; `dir-cache-time` только при здоровом SSE/fallback; `write-back 24h` — только на cutover; квоты cache согласовать с диском; удалить флаги без измеренной пользы.
15. События/очистка: batch-аллокатор событий, уменьшить per-row триггеры, проверить конкурентные writers и индексы `EXPLAIN (ANALYZE)`; бенчмарки.

### Этап 3 — Compliance, зависимости, наблюдаемость
16. Telegram: перевести на собственный `api_id`/`api_hash` (с планом переавторизации и бэкапом); серверный лимит part size под динамический appConfig (2/4 GiB) и запас rclone; проверить media-only/session pool/PFS против `tmp_sessions`; floodwait scheduler с настраиваемыми maxWait/maxRetries и отменой; задокументировать multi-instance rate limit; письменный ToS-разбор bot gateway (Bot Platform §5.2(e)) с отдельным решением.
17. Тулчейн/зависимости: Go `1.27.5`/`1.26.12`, `x/net ≥0.64`, `chi 5.5.0`, `pkg/sftp 1.13.13`; `govulncheck` по обоим HEAD; gotd/contrib/pgx/River обновлять отдельными срезами с тестами; зафиксировать риск RiverPro/varc; не менять зависимости без причины.
18. Логи/метрики: reason-поля и агрегация, отсутствие секретов; опциональные Prometheus-метрики p95/errors/cache/SSE/queue/limiter; sample config/docs parity test.

### Этап 4 — Тесты, upstream, cutover
19. Fault-injection/unit/integration/race/browser/бенчмарки; Windows и race честно `NOT-RUN`, если runner недоступен; сверить форк с upstream `v1.76.1`, убрать мёртвый код, сохранить изоляцию.
20. Cutover только по отдельному `go`: backup БД/конфига/ролей/расширений/ключей; артефакты из local HEAD; миграции `000015`–`000017`; порядок остановки mount/Plex; rollback на `2.0.12`; post-cutover проверка и 24h soak. Восстановление 234 активных файлов — после поиска внешнего источника/admin log.

## 7. Критерии приёмки

- 0 новых `Telegram message not found`; 0 `vfs reader: unexpected EOF` под 4 чтениями + upload + download.
- Независимый SHA-256 после upload/download совпадает; размер и хеш источника проверены до move.
- Plex start/seek p95 с числом попыток не хуже baseline; целевые улучшения — числами после baseline.
- Логи читаемы, классифицированы, без секретов и без штормового повтора; существующие 260 файлов блока закрыты карантином/восстановлением.
- Production не меняется без отдельного approve; schema/API-совместимость подтверждена миграцией/проверкой.

## 8. Открытые действия оператора

- Найти внешний источник/бэкап или проверить Telegram admin log для блока из 260 файлов (234 активных). Без источника восстановление невозможно.
- Подтвердить план перехода на собственный Telegram `api_id`/`api_hash` и окно переавторизации сессий.
- Отдельно согласовать production cutover и окно Plex-замеров.

## 9. Ключевые первоисточники этого аудита

Полный прошлый реестр: [sources.md](sources.md) (66+13 источников, дата 2026-11-15). Ниже — новые/уточнённые источники, проверенные 2026-12-14; версии сверялись с `go.mod`/`go.sum` и pinned-исходниками.

### Telegram
- [Uploading and Downloading Files](https://core.telegram.org/api/files) — 512 KiB part alignment, precise/non-precise download alignment, file references, `saveBigFilePart`.
- [Client configuration](https://core.telegram.org/api/config) — dynamic appConfig: `upload_max_fileparts_default=4000`, Premium `8000`, queue soft limits.
- [Error handling](https://core.telegram.org/api/errors) — `FLOOD_WAIT_X`, `FLOOD_PREMIUM_WAIT_X`, `AUTH_KEY_DUPLICATED`, auth errors.
- [Working with Data Centers](https://core.telegram.org/api/datacenter) — media/file RPC via separate sessions; `tmp_sessions` default 1; excess parallel main sessions invalidate key; PFS for >1.
- [Telegram API Terms of Service](https://core.telegram.org/api/terms) — own `api_id`, security/privacy compliance.
- [Bot Platform Developer Terms](https://telegram.org/tos/bot-developers) — §5.2(e) cloud storage via Bot Platform prohibited; §5.2(f) rate-limit bypass prohibited; §6.3 no data availability guarantee.
- [Telegram FAQ](https://telegram.org/faq) — separate accounts per phone; 2 GB/4 GB; 18-month inactivity deletion.
- [Bots FAQ](https://core.telegram.org/bots/faq) — Bot API broadcast/file limits; не путать с MTProto file limits.
- [File references](https://core.telegram.org/api/file-references) — expiry and refetch from source/message.
- [MTProto security guidelines](https://core.telegram.org/mtproto/security_guidelines) — DH, msg_key, length, session ID, msg_id replay checks.
- [Creating your Telegram application](https://core.telegram.org/api/obtaining_api_id) — sample/shared api_id limited; clients monitored.
- [Channels, supergroups, gigagroups](https://core.telegram.org/api/channel) — channel/supergroup limits context.

### gotd
- [gotd/td v0.162.0 uploader](https://raw.githubusercontent.com/gotd/td/v0.162.0/telegram/uploader/uploader.go) — per-upload threads; explicit part size disables auto-growth.
- [gotd/td v0.162.0 downloader builder](https://raw.githubusercontent.com/gotd/td/v0.162.0/telegram/downloader/builder.go) — `Stream` vs `Parallel`; CDN explicit-only.
- [gotd/td v0.162.0 pool](https://raw.githubusercontent.com/gotd/td/v0.162.0/telegram/pool.go) — `Pool`/`DC` primary/data-DC invokers; `MediaOnly` separate.
- [gotd/contrib v0.25.0 SimpleWaiter](https://raw.githubusercontent.com/gotd/contrib/v0.25.0/middleware/floodwait/simple_waiter.go) — defaults unlimited retries/wait; inline sleep bounded by context.
- [gotd/contrib v0.25.0 Waiter](https://raw.githubusercontent.com/gotd/contrib/v0.25.0/middleware/floodwait/waiter.go) — maxWait/maxRetries defaults; `Run` required.
- [gotd/contrib v0.25.0 ratelimit](https://raw.githubusercontent.com/gotd/contrib/v0.25.0/middleware/ratelimit/ratelimit.go) — token bucket around RPCs.
- [gotd/td support guide](https://raw.githubusercontent.com/gotd/td/v0.162.0/.github/SUPPORT.md) — own credentials, passive/userbot caution, rate limiting, anti-abuse risk.
- [gotd/td releases](https://github.com/gotd/td/releases) — v0.180.0 versus pinned v0.162.0.

### rclone
- [rclone mount documentation](https://rclone.org/commands/rclone_mount/) — VFS cache modes, write-back, cache quotas/age, chunking/streams, read-ahead, dir-cache, poll, no-checksum/no-modtime.
- [rclone v1.76.0 vfs source](https://raw.githubusercontent.com/rclone/rclone/v1.76.0/vfs/vfs.go) — poll loop requires `ChangeNotify`; initial PollInterval.
- [rclone v1.76.0 features source](https://raw.githubusercontent.com/rclone/rclone/v1.76.0/fs/features.go) — `ChangeNotify` contract.
- [rclone docs](https://rclone.org/docs/) — `--buffer-size` per open file, `--timeout` IO idle default 5m, `--transfers` default 4.
- [rclone releases](https://github.com/rclone/rclone/releases) — upstream v1.76.1 (2026-12-09) vs local v1.76.0 divergence.

### Go, PostgreSQL, кеш/крипто и advisories
- [Go 1.26 release notes](https://go.dev/doc/go1.26) — Green Tea GC default, faster cgo, net/http changes.
- [Go downloads](https://go.dev/dl/) — актуальные линии 1.27.5/1.26.12.
- [net/http docs](https://pkg.go.dev/net/http) — reusable Clients/Transports, close response bodies.
- [pgx v5.11.0 pool source](https://raw.githubusercontent.com/jackc/pgx/v5.11.0/pgxpool/pool.go) — defaults; zero `PingTimeout` means no separate ping timeout.
- [pgxpool docs](https://raw.githubusercontent.com/jackc/pgx/v5.11.0/pgxpool/doc.go) — pool creation does not establish connections.
- [River transactional enqueueing](https://riverqueue.com/docs/transactional-enqueueing) — same PostgreSQL transaction for data+job.
- [River releases](https://github.com/riverqueue/river/releases) — latest v0.51.2 vs local v0.48.0.
- [RiverPro repository](https://github.com/divyam234/riverpro) — pseudo-version, no tags/README/license metadata verified.
- [Ristretto v2.4.2 README](https://raw.githubusercontent.com/dgraph-io/ristretto/v2.4.2/README.md) — TinyLFU admission may drop new `Set`; eventual consistency.
- [varc pinned README](https://raw.githubusercontent.com/tgdrive/varc/d0198bd602a0/README.md) — sparse read-only cache; no multi-process locking; plaintext local files.
- [x/crypto v0.58.0 secretbox](https://raw.githubusercontent.com/golang/crypto/v0.58.0/nacl/secretbox/secretbox.go) — unique nonce requirement; chunked messages.
- [RFC 7914 scrypt](https://www.rfc-editor.org/rfc/rfc7914) — memory-hard KDF; tuning N/r/p.
- [OWASP Password Storage Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Password_Storage_Cheat_Sheet.html) — current scrypt minimums; local legacy params below equivalent minimum.
- [OSV GO-2026-7051](https://osv.dev/vulnerability/GO-2026-7051) и [GO-2026-7052](https://osv.dev/vulnerability/GO-2026-7052) — Go 1.27.4 stdlib/x-net CPU DoS; fixed 1.27.5/1.26.12 and x/net 0.64.0.
- [OSV GO-2026-6824](https://osv.dev/vulnerability/GO-2026-6824) — chi route-context mutation; fixed 5.5.0.
- [OSV GO-2026-5932](https://osv.dev/vulnerability/GO-2026-5932) — x/crypto openpgp unmaintained; not imported locally.
- [OSV GO-2026-7077](https://osv.dev/vulnerability/GO-2026-7077) — pkg/sftp request race; fixed 1.13.13.
- [OSV GO-2026-6974](https://osv.dev/vulnerability/GO-2026-6974) — otel/sdk attribute bypass; graph-only in TelDrive.

## 10. Реализованный срез и доказательства (2026-12-15)

Во время реализации файлы production, unit/конфиг, образы и данные не изменялись. Все эксперименты выполнены на изолированном стенде с отдельной PostgreSQL, отдельным VFS cache и filesystem Telegram backend.

### 10.1. Воспроизведение и результат

- До исправлений: при удалении Telegram-сообщения у тестового файла TelDrive отдавал `206` с заявленным `Content-Length`, но тело обрывалось; rclone VFS повторил загрузку до 11 раз (`error count now 1..11`, `too many errors 11/10`) и вернул `EIO`; `api.stream_failed` писался многократно с `error_kind=upstream`.
- После исправлений: тот же сценарий вернул HTTP `410` с JSON `content_unavailable` до записи заголовков (`content_range` отсутствует, тело 81 байт), time-to-response ~1 мс по стенду; rclone получил `TelDrive API error 410 (content_unavailable)` и остановился без шторма `unexpected EOF`; в mount больше нет каскада 11 повторов (`vfs cache: permanent download error`, единичные записи), а TelDrive пишет WARN `api.content_unavailable` с `error_kind=telegram_message_missing`.
- Стендовый baseline (синтетический filesystem backend, не production-числа): upload 455→461 MiB/s, download 1061→1017 MiB/s (SHA-256 совпал), HTTP range TTFB p95 3.12→2.76 мс (n=10), VFS read TTFB p95 135→137 мс (n=6), 4 параллельных VFS чтения — 4/4 PASS. Результаты сохранены в рабочем каталоге стенда.

### 10.2. Изменения

- TelDrive content path: preflight первого байта до заголовков `206`/`Content-Length`; маппинг `ErrMessageNotFound`/`ErrDocumentNotFound` в HTTP `410 content_unavailable`; reason-логи `api.content_unavailable` и закрытые `ErrorKind`; бюджет Telegram range retry снижен до `20s × 2` (ниже rclone `1m` response-header timeout).
- Authn: `rolesForUser` сохраняет причину ошибки БД/отмены вместо `ErrInvalidCredential`; вызывающие возвращают ошибку без подмены; `TouchAPIKey` обновляет `last_used_at` не чаще раза в минуту на ключ с `context.WithoutCancel` и 2s timeout, снижая конкуренцию за строку и ложные 401.
- TelDrive DB/jobs: rollup выполняется в транзакции с `teldrive.folder_size_rollup='on'`; новая миграция `000018_rollup_and_cleanup_indexes.sql` подавляет события для производственного size-update и добавляет partial indexes cleanup; `catalog.Get` не кеширует mutable folder rows; `bulkMove` включает bulk event lane; `events.retention` добавлен в config (default `168h`), periodic args при старте сверяются для существующего built-in job, catalog defaults используют configured retention; sample TOML/YAML и generated reference обновлены; `database.ping-timeout` добавлен; CSRF отвергает `same-site`/`none`; legacy SSE authority ограничен 30s.
- TelDrive performance/crypto: `downloadReader` кеширует `Cipher` по salt части (scrypt не повторяется на каждый `ReadAt` в том же запросе); `decrypter.RangeSeek` закрывает предыдущий header reader; сервер ограничивает `partSize` 2000 MiB; rclone `chunk_size` clamp снижен до 1984 MiB (3968 частей по 512 KiB, запас под Telegram ceiling); Telegram flood-wait ограничен конфигурируемыми `flood-wait-max-wait`/`flood-wait-max-retries`; при использовании встроенных sample app-id/app-hash пишется предупреждение, документация переведена на обязательные собственные credentials. Добавлена read-only команда `teldrive diagnose-content`: открывает БД и Telegram без миграций/воркеров, печатает JSON со списком активных файлов с отсутствующими Telegram-сообщениями и не изменяет данные.
- rclone: `Object.Open` валидирует ranged-ответ через `rest.CheckContentRange`; HTTP `410` маппится в object-not-found; sequential upload retry сохраняет `io.Seeker` через `seekableLimitReader`; VFS downloader различает ошибку чтения источника и записи кэша, немедленно распространяет permanent-ошибки, проверяет порог до запуска нового downloader, делает bounded exponential backoff (`100ms..2s`); SSE `401/403` теперь retry с backoff; VFS `Dir.Stat` ретраит `errDirReadInvalidated` до 3 раз (ReadDirAll сохраняет прежний error contract); добавлена offline-команда `rclone quarantine` для `QuarantineHeldCache` (без автоудаления, с проверкой manifest/исходов); `go.mod` обновлён для устранения известных advisories.
- Toolchain/deps: обновлены Go `1.27.5` (mise; Dockerfile digest `sha256:116c17d8…`; CI b6 workflows), `golang.org/x/net v0.65.0`, `golang.org/x/crypto v0.61.0`, `chi v5.5.0`, `pkg/sftp v1.13.13`.

### 10.3. Проверки

- TelDrive: `go test ./... -count=1` — 982 passed, 45 packages (Go 1.27.5).
- TelDrive integration (изолированная PostgreSQL 18, B2 approval harness): `TestFolderSizeRollupWholeTree`, `TestFolderSizeRollupSuppressesEventsBeyondCap` (513 папок, 0 событий), `TestRuntimeAppliesProductionDefaults`, `TestRuntimeSeedsFolderSizeRollupOnStart`, `TestRuntimePreservesPeriodicJobConfigurationOnRestart`, `TestBulkMoveUsesSetBasedQueries`, `TestLoginRefreshAPIKeyAndLogoutAgainstRealPostgres` — PASS.
- rclone: `go test ./backend/teldrive ./vfs/vfscache/downloaders ./vfs ./fs/chunkedreader -count=1` — 1374 passed, 4 packages (Go 1.27.5).
- `govulncheck ./...` (Go 1.27.5) для обоих модулей — `No vulnerabilities found`.
- `go test ./cmd/quarantine ./cmd/all -count=1` и сборка rclone: команда `rclone quarantine --help` доступна.
- `go test ./cmd/teldrive ./internal/app ./internal/jobs -count=1` — 103 passed, 3 packages; `teldrive diagnose-content --help` доступна; integration `TestDiagnoseBrokenContentIsReadOnly` — PASS.
- Race: TelDrive `go test -race ./internal/api ./internal/authn ./internal/transfer ./internal/jobs ./internal/telegramstore ./internal/catalog -count=1` — 367 passed, 6 packages; rclone `go test -race ./backend/teldrive ./vfs/vfscache/downloaders ./vfs -count=1` — 963 passed, 3 packages.
- Config parity: sample TOML/YAML теперь покрывают все 96 leaf-настроек (`TestSampleConfigsCoverSchemaAndParse`), неизвестные ключи отклоняются, а служебное поле `database.-` больше не протекает в `--database--`/env (`TestLoaderDoesNotExposeIgnoredFields`).
- Windows cross-build (`GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build`): оба бинаря собраны; Windows execution и race на Windows остаются `NOT-RUN`.
- Изолированный повторный mount-замер: поднят отдельный PostgreSQL/`filesystem`-backend TelDrive и rclone remote; загрузка 128 MiB прошла успешно (0.3 s). FUSE mount в этой shell-сессии запрещён (`fusermount3: mount failed: Operation not permitted`), поэтому новый 4-reader VFS-замер `NOT-RUN`; стенд и контейнер удалены. Рекомендации B5 (`vfs-read-chunk-streams 4→1`, `read-ahead` проверить на Plex-окне) остаются без production-подтверждения.
- rclone: `go test ./backend/teldrive ./vfs/vfscache/downloaders ./vfs ./cmd/quarantine ./cmd/all -count=1` — 964 passed, 5 packages (после финальных проверок).
- Стенд: собраны финальные артефакты (`teldrive-final`, `rclone-final`, Go 1.27.5), проверен upload/download SHA-256, воспроизведение/устранение missing-message шторма, baseline до/после.
- Production не изменялся: unit/конфиги/образы/БД/кэш/mount не трогались; интеграционные контейнеры и стенд остановлены после проверок.

### 10.4. Осталось до production cutover

- Перевести production на собственные Telegram `api_id`/`api_hash` (нужны credentials и окно переавторизации сессий).
- Проверить session pooling (`tmp_sessions`, media-only/PFS) на изолированном стенде перед масштабированием concurrency; провести письменный Bot Platform ToS-разбор.
- Не реализованы в этом срезе: батчинг ordered-event gate, media-only/PFS session pooling (нужна live-проверка), удаление двойного чтения `verifyLocalSource` (оценено: существующий integrity-тест запрещает убирать повторное чтение), VFS fsync batching (оценено: метаданные содержат dirty/ranges-контракт; отложено для отдельного durability-теста), реальные 4-потоковые Plex-замеры и Windows-исполнение (`NOT-RUN` без runner/окна).
- Production cutover, миграции `000015`–`000018`, backup/rollback и обновление systemd mount flags (`vfs-write-back 24h`, `vfs-read-chunk-streams` после замеров, пересмотр `no-modtime`/`vfs-fast-fingerprint`) — только после отдельного approve. Пошаговый черновик окна и rollback: [cutover-runbook-2026-12-15.md](cutover-runbook-2026-12-15.md).

### 10.5. Второй срез (2026-12-15)

- Конфигурация: неизвестные ключи TOML/YAML теперь отклоняются (`rejectUnknownConfigKeys`); `database.-` больше не попадает в defaults; `metrics.enabled` добавлен в схему, samples и generated reference.
- БД/события/блокировки: `DeleteUserEventsBefore` использует `FOR UPDATE SKIP LOCKED`; channel allocation/rollover освобождает pooled connection и advisory lock до Telegram `Create` (in-process stripe lock сохраняет одну allocation); повторные `ResolveMany` больше не переиспользуют исчерпанный selected channel; добавлена joined-выборка `GetActiveAPIKeyWithUser` (один SQL round-trip вместо key+user), `rolesForRole` переиспользуется.
- Производительность/Telegram: bounded LRU-кеш scrypt-производных ключей (256 записей, ключ — SHA-256(password+salt); benchmark `BenchmarkNewCipherCached`: `280.6 ns/op`, `720 B/op`, `3 allocs/op`); `inputChannelCached` и `documentLocationCached` кешируют access hash/локацию канала на 4 часа; кеш channel location используется в upload/copy/delete/history/download metadata.
- Наблюдаемость: опциональный `/metrics` (Prometheus, default off) с `teldrive_http_requests_total`, `teldrive_http_request_duration_seconds`, `teldrive_stream_failures_total`, `teldrive_auth_failures_total` + Go/process collectors; reason-логи `api.auth_failed`, метрики stream preflight/failure; `api.content_unavailable` и `api.stream_failed` сохраняют closed-set `error_kind`.
- rclone: `rclone quarantine` зарегистрирован в `cmd/all`; `inputChannelCached`/`documentLocationCached`; `metadata` cache; upload local verification восстановлен после проверки: тест `TestB1LocalCompletionEntryPoints/bytes` доказывает, что повторное полное чтение — обязательный integrity-контракт, отключать его нельзя.
- Compliance: [compliance-2026-12-15.md](compliance-2026-12-15.md) фиксирует api_id, part-size ceiling, flood-wait bounds, session/media-only/PFS ограничения и Bot Platform ToS; runbook дополнен B5-результатами по mount flags (`vfs-read-chunk-streams 4→1` accepted, `read-ahead 16M` NOT-RUN, риски `no-modtime`/`no-checksum`/`vfs-fast-fingerprint`).
- Проверки после последних правок (Go 1.27.5): TelDrive `go test ./... -count=1` — 985 passed, 46 packages; rclone `go test ./backend/teldrive ./vfs/vfscache/downloaders ./vfs ./fs/chunkedreader ./cmd/quarantine ./cmd/all -count=1` — 1375 passed, 6 packages; race TelDrive 391 passed, 8 packages; race rclone 964 passed, 4 packages; `go vet` и сборки обоих бинарей — OK; `govulncheck ./...` обоих модулей — `No vulnerabilities found`; интеграционные тесты channels/jobs/auth на изолированной PostgreSQL — PASS.

### 10.6. Изолированный 4-reader mount замер (2026-12-16)

- Стенд: отдельные PostgreSQL 18, filesystem Telegram backend и VFS cache; 128 MiB файл, 4 параллельных reader-а по 32 MiB. FUSE mount запускался через `sudo` на изолированной temp-точке; production не затрагивался. Каждый вариант — 3 cold + 3 warm прогона, median.
- Результаты:
  - `A streams=4, read-ahead=128M`: cold `948.2 MiB/s`, max TTFB `65.7 ms`; warm `3059.5 MiB/s`.
  - `B streams=1, read-ahead=128M`: cold `1344.8 MiB/s`, max TTFB `44.9 ms`; warm `2787.8 MiB/s`.
  - `C streams=1, read-ahead=16M`: cold `1331.8 MiB/s`, max TTFB `42.6 ms`; warm `2913.2 MiB/s`.
  - `D streams=4, read-ahead=0`: cold `783.8 MiB/s`, max TTFB `77.2 ms`; warm `2729.0 MiB/s`.
- Вывод для cutover: `vfs-read-chunk-streams 1` подтверждён и локальным 4-reader замером (+~42% cold throughput, -32% max TTFB), и B5 origin-ratio; `read-ahead 16M` допустим (не хуже 128M на локальном стенде), `0` — не использовать. Это filesystem backend без WAN/Telegram-латентности и без Plex; production p95 и origin-запросы измерить после переключения.
- Стенд, temp-файлы и контейнер удалены после замера.

### 10.7. Upstream rclone v1.76.1 security sync (2026-12-16)

- Upstream tag `v1.76.1` fetched from `https://github.com/rclone/rclone.git`; 31 commits after `v1.76.0` applied selectively on fork HEAD (not a full release merge), including GHSA fixes for `backend/local` symlink/read/write/`--links` escapes, `lib/http` client-certificate auth, `fs/config/configfile` value injection/newline injection, `backend/cache` path escape/private data, `--rc` filter/options/Host rebinding/cross-origin/inline remotes, `serve webdav` auth-proxy locks, `serve s3` empty source bucket, `serve restic` private-repos symlink, `gitannex` config command execution, `seafile` 2FA config handling, `backend/sftp`/`smb`/`storj`/`mailru`/`protondrive` fixes, `vfs` symlink creation error reporting, `operations` hash error counting.
- Two merge conflicts were import-only; `backend/local/local.go` conflict in `Hash` was resolved by keeping fork provenance/hash behavior, which calls `o.Open` and therefore inherits upstream `openRead`/`oNoFollow`/`os.Root` confinement. `fs/rc/jobs/job.go`, `lib/http`, `vfs/vfs.go` applied cleanly.
- Main repo tests after applying: `go test` affected 19 packages — **3000 passed**; seafile non-integration — **28 passed**; race on `backend/local`, `lib/http`, `fs/rc/rcserver`, `fs/config/configfile`, `backend/cache` — **839 passed**; Windows amd64 cross-build — OK; `git diff --check` — clean.
- Not merged: upstream release/docs/manual/version/gui changes and Go/dependency upgrade commits already handled separately; full `v1.76.1` merge remains a later maintenance decision.

### 10.8. Final review fixes (2026-12-16)

- `channels.Service`: advisory lock again spans Telegram channel creation and persistence in `ResolveMany`/`rollover` so multiple API replicas cannot create duplicate channels; the process-local mutex remains as a local serialization layer, and `ResolveMany` keeps the corrected capacity loop. Allocation failure reporting reuses the held connection instead of acquiring a second pool slot. Isolated PostgreSQL integration tests for concurrent rollover/resolve-many PASS.
- `vfs/vfscache/downloaders`: a stale permanent error (`410`/`404`) could close waiters for a new healthy downloader because `lastErr` was checked before a fresh download started. Permanent/max-error/no-space checks now run only when no downloader is active, and error/retry state resets after failing waiters. Added `TestDownloaders/StalePermanentErrorDoesNotFailFreshDownload`.
- Verification after these edits: TelDrive `go test ./... -count=1` — **987 passed, 46 packages**; rclone `go test ./backend/teldrive ./vfs ./vfs/vfscache/downloaders ./cmd/quarantine ./cmd/all -count=1` — **966 passed, 5 packages**; rclone race same core packages — **965 passed, 3 packages**; `git diff --check` — clean.

### 10.9. Full review follow-up (2026-12-20)

- `internal/config`: config-file aliases are normalized before merging defaults, so `snake_case`/mixed-case keys resolve to the same canonical keys without shadowing by defaults; unknown keys remain rejected and duplicate aliases fail with `ErrInvalid`. Added `TestLoaderAcceptsNormalizedConfigKeyAliases` and `TestLoaderRejectsUnknownConfigKeys` remains green.
- `internal/localtelegram`: added `OpenReadOnly`, which neither creates directories nor runs upload recovery/save-state, and rejects mutating RPCs. Added `MessagesGetHistory` pagination so `diagnose-content` can list local filesystem history. Added `TestOpenReadOnlyDoesNotMutateAndListsHistory`.
- `internal/app`: `DiagnoseBrokenContent` now builds Telegram components in read-only mode (skipping the download client pool for remote mode); filesystem diagnostics use `OpenReadOnly`.
- `rclone backend/teldrive`: `Abort` runs deletion with a detached 30s timeout so failed transfers still clean up after parent context cancellation; added canceled-context regression coverage.
- `rclone vfs/vfscache/downloaders`: terminal permanent/no-space/max-error handling no longer depends on having zero active downloaders; retries are gated by bounded backoff, and `Download`/`EnsureDownloader` reject work after `Close` starts. Added tests for closed-state rejection and terminal errors with an active downloader.
- `internal/metrics`: metrics assertion no longer assumes a fresh process-level counter, making repeated test runs (`-count=2`) deterministic.
- Verification: TelDrive `go test ./... -count=1` — **989 passed, 46 packages**; rclone `go test ./backend/teldrive ./vfs/vfscache/downloaders ./vfs ./cmd/quarantine ./cmd/all -count=1` — **970 passed, 5 packages**; targeted race tests passed; `go vet` clean; `git diff --check` clean.

### 10.10. Final independent review fixes (2026-12-20)

- `diagnose-content` remote backend: added `DatabaseClientProvider.WithReadOnly`; `databaseSessionStorage.StoreSession` is a no-op in read-only mode, so gotd session rotation during diagnostics no longer updates PostgreSQL. Unit coverage added in `internal/telegramstore/factory_test.go`.
- Channel allocation lock: replaced the fixed 64-mutex stripe and blocking `Lock()` with per-user context-aware gates (`acquireAllocationLock`), so cancellation while waiting returns promptly and unrelated users do not serialize. `internal/channels/service_test.go` covers canceled-context behavior; targeted PostgreSQL channel tests pass.
- Preference/upload part-size ceiling: aligned server preference validation (`2000 MiB`), TypeSpec contract, generated OpenAPI/ogen/UI schema, and `ui/src/lib/preferences.ts` (`MAX_PART_SIZE_MIB = 2000`). Added `internal/authn/preferences_validation_test.go` and an integration rejection case for 2016 MiB next to the existing 2 GiB regression. Legacy oversized stored preferences are clamped to `2000 MiB` on read, so a previous 2 GiB selection cannot produce an upload rejected by `negotiatePartSize`.
- Verification after these edits: TelDrive `go test ./... -count=1` — **1000 passed, 46 packages**; race for `internal/authn ./internal/channels ./internal/telegramstore ./internal/app ./internal/api` — **280 passed, 5 packages**; TypeSpec lint — pass; UI `tsc` — pass; targeted PostgreSQL integration (preferences + channel resolution/rollover) — pass.

### 10.11. Final rclone review fixes (2026-12-20)

- `vfs/vfscache/downloaders`: canceled `Downloaders` context now fails pending waiters with `context.Canceled` instead of leaving them blocked when retry scheduling is disabled; `Download`/`EnsureDownloader` reject canceled context, remove closed downloaders before clearing stale state, and late errors from removed downloaders are ignored (`countErrorsFor`). Regression tests added for canceled waiters, stale terminal state, and late errors.
- `backend/teldrive`: `newSeekableLimitReader` unwraps an unbuffered `*accounting.Account` via `WithSeeker`, so normal copy/RcatSize wrappers can replay a part after retryable HTTP failures; test added.
- `backend/local`: default skipped-symlink mode now confines reads, lstat/NewObject, directory creation, and file opens through `os.Root`; parent symlink escapes are rejected for both reads and writes. Regression test `TestSkippedSymlinkParentCannotEscapeLocalRoot` added.
- Verification after these edits: rclone `go test ./vfs/vfscache/downloaders ./backend/teldrive ./backend/local ./vfs -count=1` — **1184 passed, 4 packages**; race for `./vfs/vfscache/downloaders ./backend/teldrive ./backend/local` — **626 passed, 3 packages**; `git diff --check` — clean.

### 10.12. Production error confirmation (2026-12-20)

- Read-only check of the production host: `rclone-teldrive` main process started 2026-12-15, binary `/usr/bin/rclone v1.75.4-homecloud.2`, TelDrive container `ghcr.io/tgdrive/teldrive:2.0.12`; these are the old artifacts, not the fixed workspace builds.
- Retained TelDrive logs from 2026-12-20 18:10–18:11 contain 4,680 `api.stream_failed` entries across 11 file IDs, all with `error=Telegram message not found`. The file named in the rclone `unexpected EOF` log maps to one of these IDs in PostgreSQL, so the shown VFS error is the same preflight-missing-message truncation chain.
- Fixed source behavior: TelDrive preflight fails before `206` headers with `410 content_unavailable`, and rclone validates ranged responses and classifies terminal source errors without retry storms. Targeted regressions pass: TelDrive `internal/api`+`internal/metrics` 10 passed, rclone `vfs/vfscache/downloaders`+`backend/teldrive` 12 passed.
- Production is not fixed yet because the old rclone process and TelDrive image were not restarted or replaced. Cutover remains gated on separate approval; leftover test containers observed on the host were not modified.

### 10.13. Staged cutover artifacts (2026-12-20)

- Built staged binaries from current workspace (dirty relative to `teldrive-enchanced` `75e57d8` and `rclone-enchanced` `e3616a761`) with Go 1.27.5 after rebuilding UI assets.
- Artifacts in `/tmp/teldrive-rclone-cutover-20261220/`: `teldrive` SHA-256 `f443a8e82d776cd2ccf375ea2ca339111726d4dd814d4c3b8caa6dd374c14a0a`; `rclone` SHA-256 `01c61ad820550a240ab38e6718056a53ae26d656cbd661b38d25a178a8ef01ea`.
- Smoke checks: `teldrive version` (`cutover-20261220`, commit `75e57d8`, dirty), `rclone version` (`v1.76.0-cutover-20261220.e3616a761`), `teldrive diagnose-content --help`, `rclone quarantine --help`; binaries are Linux x86-64. Not deployed; dirty worktrees must be committed/reviewed before a production artifact is approved.

### 10.14. PR commits (2026-12-20)

- Committed and pushed to `ViktorsBaikers/teldrive-enchanced` branch `b7-restore-release-readiness` (PR #1): `22293419b3ffd2543f0062b838a9843db820a55d` (`fix: harden streaming integrity, events, and config validation`; 66 paths). Follow-up UI fix: `22d57ca4d82b74554fd03494f6c3704d8dcf7e55` (`test(ui): align part-size cap expectation with 2000 MiB limit`).
- Committed and pushed to `ViktorsBaikers/rclone-enchanced` branch `b7-restore-release-readiness` (PR #1): `391620f306cc92c00da7e9f2112b2c3f45536e8f` (`fix: harden teldrive client, VFS downloaders, and upstream security`; 67 paths).
- Validation on committed trees: `gofmt -l` clean; TelDrive `go vet ./...` clean with staged UI assets; rclone `go vet` clean on changed packages; TelDrive UI lint and typecheck pass. Initial TelDrive CI run `50663088069` failed only the stale e2e expectation `2,048` vs `2,000`; fixed in `22d57ca` and targeted Playwright regression passed (`1 passed`). Follow-up CI run `50664087003` on `22d57ca` completed with **success**.
- Clean PR worktrees restored at `<CACHE>/teldrive-rclone-worktrees/{teldrive-b7,rclone-b7}` (the earlier `/tmp` paths were removed by the host). In the clean rclone worktree: `go test ./backend/teldrive ./vfs/vfscache/downloaders ./vfs ./cmd/quarantine ./cmd/all -count=1` — **974 passed, 5 packages**; race `go test -race ./vfs/vfscache/downloaders ./backend/teldrive -count=1` — **415 passed, 2 packages**.

### 10.15. Clean-commit staged binaries (2026-12-20)

- Rebuilt staged artifacts from clean PR commits in the persistent cache: TelDrive `22d57ca` (`cutover-20261220`, clean) SHA-256 `5ba6b42697c7680fcf3f267313a9a432bb1bd48cd11c8b824d0fb648dd42396d`; rclone `391620f30` (`v1.76.0-cutover-20261220.391620f30`) SHA-256 `0bd5bc54fc11632fd61334a9b3a22de4abe946d5c1ccbef344d8c80433d4606d`.
- Binaries are in `<CACHE>/teldrive-rclone-cutover/20261220/` and remain not deployed to production. Smoke after rebuild: `teldrive version` (`cutover-20261220`, commit `22d57ca`), `rclone version` (`v1.76.0-cutover-20261220.391620f30`), `teldrive diagnose-content --help`, `rclone quarantine --help` — OK.
