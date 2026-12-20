# Источники исследования TelDrive + rclone

Дата исследования: 2026-11-15. Статус: исследовательские материалы, не доказательство производительности или полного соответствия условиям Telegram.

Исследователь PrimarySourcesEvidence прочитал 66 содержательных страниц вне документации Telegram и 13 страниц Telegram. Ни поисковая выдача, ни неоткрывшиеся ссылки, ни выдержки Context7 не включены в этот счёт. Оркестратор дополнительно проверил основные условия Telegram, локальные исходники, работающую систему и сравнения upstream. Ниже — реестр прочитанных источников, а не рекомендация применить все описанные возможности.

## Версии и достоверность

В обоих checkout требуется Go 1.26.0. На хосте обнаружен Go 1.27.4; работающий rclone также собран Go 1.27.4. Требование go.mod не равно версии запущенного бинарника.

TelDrive закрепляет gotd/td v0.162.0, gotd/contrib v0.25.0, pgx v5.11.0, River v0.48.0, Goose v3.28.0, Ristretto v2.4.2 и varc d0198bd602a0. RiverPro использует отдельный fork c1cb2a3c669a. go.sum подтверждает контрольные суммы модулей, но не является обычным lockfile.

Context7 использован для gotd, pgx и rclone через resolve/query. Для pgx найдено соответствие v5.11.0. Для gotd каталог предлагал v0.134.0 и материал основной ветки; поведение закреплённой версии сверено с исходниками v0.162.0. Документация сайтов rclone/TelDrive обновляется независимо от форков и не доказывает локальное поведение. Реальная БД: PostgreSQL 18.7, проверено SELECT version() внутри read-only транзакции.

## 66 дополнительных источников

### rclone

1. [Mount/VFS](https://rclone.org/commands/rclone_mount/) — full-кеш хранит разреженные диапазоны; read-ahead использует диск; открытые файлы могут превышать целевой размер кеша.
2. [Usage and tuning](https://rclone.org/docs/) — различаются повторы операций, повторы всей команды, TPS HTTP, число передач и таймаут простоя.
3. [FAQ](https://rclone.org/faq/) — remote-to-remote обычно передаёт данные через хост; настройка GC меняет баланс CPU и памяти.
4. [HTTP backend](https://rclone.org/http/) — отключение HEAD ухудшает доступность метаданных; HTTP backend только для чтения.
5. [Backend overview](https://rclone.org/overview/) — поддержка хешей, времени и необязательных функций зависит от backend.
6. [Check](https://rclone.org/commands/rclone_check/) — сравнение размера слабее проверки содержимого; --download требует чтения данных.
7. [Move](https://rclone.org/commands/rclone_move/) — при fallback источник удаляется после успешного копирования; журнал операций не равен доказательству конечного состояния.
8. [Copy](https://rclone.org/commands/rclone_copy/) — не удаляет лишние файлы назначения; --no-traverse меняет стоимость обхода.
9. [Sync](https://rclone.org/commands/rclone_sync/) — удаляет лишние файлы назначения; фильтры и ошибки влияют на удаление.
10. [Remote control](https://rclone.org/rc/) — доступ к RC даёт широкие полномочия над доступными файлами и конфигурацией.
11. [RC daemon](https://rclone.org/commands/rclone_rcd/) — серверные HTTP-таймауты и таймаут простоя передачи имеют разную семантику.
12. [Crypt](https://rclone.org/crypt/) — доступ к underlying remote обходит шифрующую обёртку.
13. [Backend commands](https://rclone.org/commands/rclone_backend/) — необязательные возможности backend нельзя предполагать без проверки.
14. [Filtering](https://rclone.org/filtering/) — фильтры меняют выбор файлов для move/sync; purge не подчиняется обычным фильтрам.
15. [Obscure](https://rclone.org/commands/rclone_obscure/) — obscuring обратим и не заменяет шифрование конфигурации.

### Plex

Следующие страницы изучены до уточнения границ. Пользователь исключил улучшение и проверку транскодирования из дальнейших работ; остаётся воспроизведение исходного качества.

16. [Direct Play / Direct Stream](https://support.plex.tv/articles/200250387-streaming-media-direct-play-and-direct-stream/) — Direct Stream меняет контейнер, а не обязательно видеоданные; несовместимые субтитры могут вызвать транскодирование.
17. [Buffering causes](https://support.plex.tv/articles/201575036-why-is-my-video-stream-buffering/) — нехватка сети отличается от нехватки мощности декодирования/кодирования.
18. [Transcoder settings](https://support.plex.tv/articles/transcoder/) — временное хранилище транскодера не рекомендуется размещать на сетевом ресурсе или внутри медиатеки; дальнейшая настройка вне согласованного объёма.
19. [Bandwidth limits](https://support.plex.tv/articles/227715247-server-settings-bandwidth-and-transcoding-limits/) — средний битрейт скрывает пики; размер клиентского буфера влияет на необходимую полосу.
20. [Hardware acceleration](https://support.plex.tv/articles/115002178853-using-hardware-accelerated-streaming/) — поддержка зависит от кодека, оборудования и драйвера; дальнейшая работа вне объёма.
21. [Automatic quality](https://support.plex.tv/articles/115007570148-automatically-adjust-quality-when-streaming/) — адаптивное качество связано с транскодированием; не использовать как способ улучшить результаты исходного качества.
22. [Quality suggestions](https://support.plex.tv/articles/quality-suggestions/) — настройка Original сама по себе не доказывает Direct Play.
23. [Choosing quality](https://support.plex.tv/articles/201767273-how-do-i-choose-the-right-streaming-quality-in-an-app/) — удалённый просмотр зависит также от исходящего канала сервера Plex.
24. [Dashboard](https://support.plex.tv/articles/200871837-status-and-dashboard/) — сведения о сессии показывают фактический режим; график исходящего трафика Plex не измеряет Telegram ingress.
25. [Server logs](https://support.plex.tv/articles/200250417-plex-media-server-log-files/) — расположение логов зависит от платформы; диагностические архивы имеют ограничения состава.

### Go

26. [Diagnostics](https://go.dev/doc/diagnostics) — CPU-профиль не измеряет ожидание I/O; heap, mutex, block и trace отвечают на разные вопросы.
27. [GC guide](https://go.dev/doc/gc-guide) — GOMEMLIMIT является мягким пределом, а не жёстким ограничением RSS.
28. [Pipelines](https://go.dev/blog/pipelines) — выход потребителя требует отмены производителей; большой буфер не заменяет cancellation.
29. [Context](https://go.dev/blog/context) — отмена запроса должна доходить до работы backend.
30. [HTTP source, Go 1.26.0](https://raw.githubusercontent.com/golang/go/go1.26.0/src/net/http/doc.go) — переиспользовать потокобезопасные transports/clients, закрывать response bodies.
31. [pprof source, Go 1.26.0](https://raw.githubusercontent.com/golang/go/go1.26.0/src/net/http/pprof/pprof.go) — регистрация на DefaultServeMux может открыть диагностические обработчики; cmdline раскрывает аргументы процесса.
32. [PGO](https://go.dev/doc/pgo) — профиль должен представлять реальную нагрузку; микробенчмарк не заменяет такой профиль.
33. [Race detector](https://go.dev/doc/articles/race_detector) — обнаруживает гонки только на выполненных путях.
34. [Release history](https://go.dev/doc/devel/release) — проверять актуальные поддерживаемые линии и исправления, а не обновлять только номер в go.mod.
35. [Go 1.26 notes](https://go.dev/doc/go1.26) — изменения GC и инструментов требуют сопоставления с фактической версией сборки.
36. [Dependency management](https://go.dev/doc/modules/managing-dependencies) — go.mod и go.sum сохраняют требования и проверку целостности загрузок.
37. [Vulnerability management](https://go.dev/doc/security/vuln/) — достижимость уязвимого кода важнее самого присутствия зависимости; сканирование в этом аудите не выполнялось.

### Зависимости и PostgreSQL

38. [pgx v5.11.0 README](https://raw.githubusercontent.com/jackc/pgx/v5.11.0/README.md) — библиотека уже предоставляет pooling, batching, COPY и tracing.
39. [pgxpool v5.11.0](https://raw.githubusercontent.com/jackc/pgx/v5.11.0/pgxpool/doc.go) — создание пула не доказывает доступность БД.
40. [gotd downloader v0.162.0](https://raw.githubusercontent.com/gotd/td/v0.162.0/telegram/downloader/builder.go) — Stream(io.Writer) и Parallel(io.WriterAt) имеют разные требования; CDN не появляется автоматически.
41. [gotd uploader v0.162.0](https://raw.githubusercontent.com/gotd/td/v0.162.0/telegram/uploader/uploader.go) — число потоков применяется к отдельной загрузке; явный part size отменяет автоматический подбор.
42. [gotd/contrib flood waiter v0.25.0](https://raw.githubusercontent.com/gotd/contrib/v0.25.0/middleware/floodwait/waiter.go) — требуется Run; предел ожидания отдельной попытки не равен общему deadline операции.
43. [Ristretto v2.4.2](https://raw.githubusercontent.com/dgraph-io/ristretto/v2.4.2/README.md) — новые Set могут не попасть в кеш; admission не гарантирует мгновенную видимость.
44. [River transactional enqueueing](https://riverqueue.com/docs/transactional-enqueueing) — постановка задания в одной транзакции с изменением данных устраняет разрыв commit/enqueue.
45. [Goose v3.28.0](https://raw.githubusercontent.com/pressly/goose/v3.28.0/README.md) — порядок миграций и способ встраивания SQL являются частью процедуры обновления.
46. [errgroup v0.23.0](https://raw.githubusercontent.com/golang/sync/v0.23.0/errgroup/errgroup.go) — Go блокируется при достижении лимита; менять лимит при активных исполнителях нельзя.
47. [EXPLAIN](https://www.postgresql.org/docs/current/using-explain.html) — cost не является временем выполнения и не учитывает передачу результата клиенту.
48. [pg_stat_statements](https://www.postgresql.org/docs/current/pgstatstatements.html) — первичное включение через shared_preload_libraries может требовать перезапуска; текущий запрет перезапусков сохраняется.
49. [Vacuuming](https://www.postgresql.org/docs/current/routine-vacuuming.html) — VACUUM FULL переписывает таблицу и требует сильной блокировки; не использовать как слепую оптимизацию.
50. [Multicolumn indexes](https://www.postgresql.org/docs/current/indexes-multicolumn.html) — порядок предикатов и условия skip scan требуют проверки конкретного плана.
51. [Backups](https://www.postgresql.org/docs/current/backup.html) — SQL dump, файловая копия и непрерывное архивирование дают разные гарантии восстановления.
52. [Version policy](https://www.postgresql.org/support/versioning/) — minor и major обновления имеют разные процедуры; в полученной таблице замечена неоднозначная отметка поддержки PostgreSQL 14 рядом с прошедшей датой окончания.

### TelDrive/upstream

53. [Upstream README](https://github.com/tgdrive/teldrive) — предупреждает о потере доступа к аккаунту/файлам и рекомендует независимые копии.
54. [Issue #651](https://github.com/tgdrive/teldrive/issues/651) — сообщение о неизвестных размерах старых частей и медленном первом открытии; сообщение пользователя не равно измерению этой установки.
55. [PR #650](https://github.com/tgdrive/teldrive/pull/650) — предложение исправить пустые 206 при сбое до первого байта; наличие PR не доказывает merge.
56. [Issue #649](https://github.com/tgdrive/teldrive/issues/649) — обсуждение числа ботов и ошибок отмены; чужие скорости не являются нашим baseline.
57. [Performance](https://tgdrive.github.io/teldrive/advanced/performance) — concurrency и буферы умножаются по слоям и запросам; connection pools умножаются по процессам.
58. [Download cache](https://tgdrive.github.io/teldrive/configuration/download-cache) — кеш содержит plaintext, использует проверку доступа и версии; квоты мягкие, каталог нельзя делить между процессами.
59. [Upgrading](https://tgdrive.github.io/teldrive/deployment/upgrading) — запуск и check могут менять схему БД; возврат старого бинарника не всегда является откатом.
60. [Backup/recovery](https://tgdrive.github.io/teldrive/deployment/backup-and-restore) — требуются БД, signing/data keys, все используемые ключи содержимого и конфигурация.

### Дополнительные проверки исходников и протоколов

61. [SQL dumps](https://www.postgresql.org/docs/current/backup-dump.html) — pg_dump не включает роли и tablespaces уровня кластера; согласованность снимков разных БД не возникает автоматически.
62. [varc d0198bd602a0](https://raw.githubusercontent.com/tgdrive/varc/d0198bd602a0/README.md) — библиотечные defaults отличаются от defaults TelDrive; межпроцессная блокировка каталога не предоставляется.
63. [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html) — single-part 206 требует правильного Content-Range; Content-Length описывает возвращаемый диапазон.
64. [pgx transaction source](https://raw.githubusercontent.com/jackc/pgx/v5.11.0/tx.go) — отмена context не заменяет явный rollback/commit.
65. [Upstream file queries](https://raw.githubusercontent.com/tgdrive/teldrive/HEAD/db/queries/files.sql) — owner/status-фильтры, keyset pagination и generation участвуют в согласованности каталога. Ссылка HEAD изменяемая.
66. [Block-hash migration](https://raw.githubusercontent.com/tgdrive/teldrive/HEAD/db/migrations/000002_part_block_hashes.sql) — BLAKE3 блоки приложения не следует путать с проверкой Telegram CDN. Ссылка HEAD изменяемая.

## 13 источников Telegram

T1. [API terms](https://core.telegram.org/api/terms) — собственный api_id, требования безопасности и прозрачности.
T2. [General terms](https://telegram.org/tos) — при чтении получен региональный redirect /tos/eu; применимость региональной части к пользователю не устанавливалась.
T3. [File transfers](https://core.telegram.org/api/files) — upload part alignment, временное хранение частей, финализация, download alignment и серверная конфигурация.
T4. [API errors](https://core.telegram.org/api/errors) — FLOOD_WAIT_X, ошибки авторизации и миграции DC имеют разную семантику.
T5. [CDN](https://core.telegram.org/cdn) — CDN предназначен для определённых популярных публичных данных; требует криптографической проверки.
T6. [MTProto security](https://core.telegram.org/mtproto/security_guidelines) — проверки криптографии, session, replay и длины сообщений.
T7. [File references](https://core.telegram.org/api/file-references) — ссылки истекают; для обновления нужен исходный контекст сообщения.
T8. [upload.getFile](https://core.telegram.org/method/upload.getFile) — разрешённые параметры запроса и ошибки; возможность метода не равна договорной допустимости приложения.
T9. [upload.saveBigFilePart](https://core.telegram.org/method/upload.saveBigFilePart) — временная загрузка части не означает завершение хранения файла.
T10. [API registration](https://core.telegram.org/api/obtaining_api_id) — собственный API ID и наблюдение за неофициальными клиентами.
T11. [Privacy](https://telegram.org/privacy) — cloud chats не равны Secret Chats по модели шифрования.
T12. [Bot Developer Terms](https://telegram.org/tos/bot-developers) — §5.2(e) прямо упоминает внешние cloud storage sites; §5.2(f) запрещает обход ограничений; §6.3 не гарантирует постоянную доступность данных.
T13. [Bots FAQ](https://core.telegram.org/bots/faq) — ограничения broadcast и hosted Bot API нельзя автоматически переносить на MTProto file RPC.

## Дополнительная проверка upstream оркестратором

- [TelDrive compare](https://api.github.com/repos/tgdrive/teldrive/compare/1b69a80f90f159d2c110c0b37106d44652067ac1...main): на момент запроса status=identical, ahead_by=0, behind_by=0. Чистый локальный checkout совпадает с upstream main по commit.
- [rclone compare](https://api.github.com/repos/rclone/rclone/compare/ddd4d031cbf5c0eefec31e51b7f1906e35a4acd0...master): status=diverged; upstream head b0ef5f6, merge base 4f19e9cd6f442282d7fa8d5fdbd28ebb68be1131; 243 upstream-only commits и 7 commits со стороны сравниваемой старой fork revision. Локальный HEAD добавляет ещё один commit. Полный список 243 изменений не оценивался; числа не означают необходимость немедленного merge.

## Ограничения

Не удалось содержательно получить River v0.48.0 README и некоторые pkg.go.dev страницы; для net/http использованы tagged Go sources. Совместимость RiverPro fork отдельно не доказана. Ни этот реестр, ни Context7 не заменяют проверку кода закреплённых версий.

Пользователь после обсуждения явно разрешил рассматривать решения, противоречащие условиям Telegram, с оценкой выигрыша и риска. Это исключает заявление о полном соответствии правилам или гарантии отсутствия блокировок. Риск потери Telegram-файлов принят; внешняя копия всей медиатеки не входит в план.
