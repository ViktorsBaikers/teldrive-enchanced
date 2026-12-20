# Cutover runbook TelDrive + rclone

Статус: черновик для отдельного approve. Ни один шаг этого документа не выполнен на production. Production-сервисы, БД, образы, конфиги и mount не изменялись.

## 0. Условия старта

- Отдельное явное разрешение владельца на cutover и окно обслуживания.
- Собственные Telegram `api_id`/`api_hash` зарегистрированы; план переавторизации существующих сессий согласован (смена credentials может потребовать повторного входа).
- Есть свежий проверяемый backup PostgreSQL, конфигурации TelDrive, ключей шифрования/подписи, ролей/расширений БД, `rclone.conf` и systemd unit/drop-ins. Секреты и приватные пути не попадают в Git/Markdown.
- Миграции `000015`–`000018` проверены на копии production-БД; совместимость отката на образ `2.0.12` проверена или зафиксирован план восстановления БД из backup (миграции `000016`–`000018` forward-only).
- Изолированный стенд прошёл приёмку: 0 новых `Telegram message not found`, 0 `unexpected EOF` под 4 чтениями + upload + download, независимый SHA-256 после upload/download совпал, Plex start/seek p95 не хуже baseline.
- Собственные Telegram credentials и смена `api_id` не применяются в одном окне с непроверенным restore.

## 1. Артефакты

1. TelDrive собран из clean PR commit `22d57ca` (`ViktorsBaikers/teldrive-enchanced`, branch `b7-restore-release-readiness`), Go `1.27.5`: `<CACHE>/teldrive-rclone-cutover/20261220/teldrive`, version `cutover-20261220`, SHA-256 `5ba6b42697c7680fcf3f267313a9a432bb1bd48cd11c8b824d0fb648dd42396d`. CI run `50664087003` — success. Production image ещё предстоит собрать из этого бинарника/коммита; digest записать при сборке.
2. rclone собран из clean PR commit `391620f30` (`ViktorsBaikers/rclone-enchanced`, branch `b7-restore-release-readiness`), Go `1.27.5`: `<CACHE>/teldrive-rclone-cutover/20261220/rclone`, version `v1.76.0-cutover-20261220.391620f30`, SHA-256 `0bd5bc54fc11632fd61334a9b3a22de4abe946d5c1ccbef344d8c80433d4606d`.
3. Проверить артефакты на изолированном стенде и сверить с baseline (smoke `teldrive version`, `rclone version`, `teldrive diagnose-content --help`, `rclone quarantine --help` уже прошли на clean-артефактах).
4. Сохранить текущие production-артефакты для отката: образ `ghcr.io/tgdrive/teldrive:2.0.12` (`sha256:aeb7071a…`) и текущий rclone binary (`/usr/bin/rclone`, `v1.75.4-homecloud.2`).

## 2. Backup перед окном

1. Остановить изменения данных (Plex playback, uploads) на время backup.
2. Сделать `pg_dump` production-БД и проверить восстановление в отдельную disposable БД.
3. Зафиксировать роли, расширения (`pgcrypto`, `pg_trgm`), схему и владельцев.
4. Сохранить копии конфигураций и ключей вне репозитория; проверить права `0600`.
5. Записать текущий список затронутых файлов/каналов из read-only отчёта; не запускать destructive orphan cleanup.

## 3. Порядок переключения (после отдельного go)

1. Дождаться завершения активных Plex-сессий и uploads.
2. Остановить `rclone` mount unit; убедиться, что FUSE-точка размонтирована. Не удалять dirty cache.
3. Остановить TelDrive container/сервис (без автоматического `compose up`/updater).
4. Применить миграции `000015`–`000018` под новым образом; проверить логи миграций и health.
5. Запустить новый TelDrive; проверить `/health/live`, `/health/ready`, `/api/v1/me`, listing и range GET.
6. Обновить rclone binary и unit flags только в согласованном окне:
   - `--vfs-write-back 24h` (текущее production значение `2h` не соответствует требованию);
   - `--vfs-read-chunk-streams` — поставить `1`: B5 reference-r3 дал `origin_request_count_per_logical_byte 0.000000858307` (цель `<=0.00000289`, verdict `accept`), а изолированный 4-reader замер 2026-12-16 (filesystem backend, 3 cold-прогона) показал `948.2→1344.8 MiB/s` и TTFB `65.7→44.9 ms` при `4→1`; production Plex-замер всё равно нужен после переключения;
   - `--vfs-read-ahead` — изолированный замер 2026-12-16: `128M→16M` при streams=1 дал сопоставимый cold (`1331.8 vs 1344.8 MiB/s`) и warm (`2913.2 vs 2787.8 MiB/s`); допустимо `16M` на cutover, но Telegram-сеть может отличаться, поэтому после переключения сравнить p95; `0` ухудшил cold (`783.8 MiB/s` при streams=4), не использовать;
   - `--vfs-fast-fingerprint` — сохранить только если реальный backend fingerprint совпадает; для TelDrive backend флаг может быть инертен (проверить по `rclone backend features`);
   - `--no-checksum` — не отключает серверный manifest hash, но rclone не проверяет локальные hash при copy; использовать только после проверки, что независимый SHA-256 и серверный manifest остаются обязательными;
   - `--no-modtime` — не включает реальный mtime для Plex; проверить на тестовой библиотеке, прежде чем оставлять (Plex может пересканировать/неверно определять изменения);
   - `--timeout 1m` оставить согласованным с серверным бюджетом `20s × 2`;
   - квоты cache (`--vfs-cache-max-size`, `--vfs-cache-min-free-space`) согласовать с фактическим свободным местом; помнить, что открытые/dirty файлы не эвиктятся.
7. Запустить mount; проверить, что SSE ordered stream подключается, директории обновляются, Plex видит библиотеку.

## 4. Post-cutover проверки

1. HTTP range: 206, корректные `Content-Range`/`Content-Length`, 416 на невалидный диапазон.
2. VFS: чтение, seek, cache miss/hit, 4 параллельных чтения + upload + download; 0 `unexpected EOF`.
3. Upload: получить ID, дождаться complete, независимо скачать и сравнить SHA-256; проверить отсутствие дубликатов/осиротевших сессий.
4. Plex: original-quality Direct Play, старт и seek; записать p95 с числом попыток.
5. Логи: проверить отсутствие `Telegram message not found`, `api.stream_failed`, шторма `unexpected EOF`, 401-спама и секретов.
6. БД: проверить размеры папок, события, periodic jobs и отсутствие ошибок rollup.
7. 24-часовой soak; после него — анализ ошибок и cache usage.

## 5. Abort/rollback

- Abort при: missing-content ошибке на новом файле, росте 5xx/401, Plex I/O errors, падении миграции, неверном SHA-256 или переполнении диска.
- Rollback: остановить новый rclone mount и TelDrive; вернуть прежний rclone binary и unit flags; вернуть образ `2.0.12`, если схема с ним совместима; иначе восстановить БД из backup, затем запустить `2.0.12`.
- Совместимость прежнего образа со схемой после слияния с 2.0.19 доказана только для start/ready/list при `jobs.run-workers=false`; bulk-операции более 512 строк, fork-guarded uploads и workers-on небезопасны (см. `b7-rollback.md`, «Known limits after the 2.0.19 merge»).
- После rollback проверить `/health`, range GET, Plex playback и отсутствие новых ошибок. Не удалять dirty cache и не запускать orphan cleanup.

## 6. Восстановление повреждённых файлов

- До восстановления независимого источника не запускать destructive orphan cleanup.
- Для 234 активных файлов использовать только проверенный внешний источник/бэкап или результат Telegram admin log; после загрузки сверять SHA-256 и размер.
- Если источник отсутствует — пометить/изолировать файлы в отчёте, не удаляя автоматически; решение об удалении метаданных/записей принимает владелец.

## 7. Решения, требующие отдельного approve

- Переход на собственные Telegram `api_id`/`api_hash` и переавторизация сессий.
- Изменение production `telegram.rate-limit` (сейчас `false`), `download-bots=32`, `upload-threads=8` и flood-wait лимитов.
- Внедрение session pooling (`tmp_sessions`/media-only/PFS) после проверки на изолированном live Telegram-стенде.
 - Письменный разбор Bot Platform ToS для используемых bot-сценариев.
- Проверка media-only/session pool/PFS и Bot Platform ToS: см. [compliance-2026-12-15.md](compliance-2026-12-15.md); live-проверка не выполнялась.
