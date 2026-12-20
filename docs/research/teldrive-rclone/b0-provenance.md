# B0 provenance

Read-only observations. Runtime labels do not attest binary identity. Unknown is not PASS.

```json
{
  "baseline": "NOT-RUN",
  "commands_available": {
    "bun": true,
    "chromium": false,
    "docker": true,
    "ffmpeg": false,
    "ffprobe": false,
    "fusermount3": true,
    "go": true,
    "node": true,
    "rclone": true
  },
  "dirty_cache": "unavailable",
  "effective_config": "unavailable",
  "free_space": "unavailable",
  "host_arch": "amd64",
  "host_os": "linux",
  "observed_at": "2026-11-15T16:13:56Z",
  "playback_capability": "unverified",
  "plex_runtime": {
    "image_id": "sha256:d6e045dac4ea2ccb94e0aa4441e02dbec9c9d306d650814eb33d20ad497a2107",
    "repo_digests": [
      "sha256:d6e045dac4ea2ccb94e0aa4441e02dbec9c9d306d650814eb33d20ad497a2107"
    ],
    "revision_label": "a614621d4521d601a3df0c34b7863a1c8e3d1c7e",
    "runtime_binary_sha256": "unavailable",
    "version_label": "1.43.5.11079-b3b13e506-ls332"
  },
  "rclone-enchanced": {
    "checkout_dirty": false,
    "checkout_sha": "70ab5e0e14fc98532a429d56dd8980738853fe63"
  },
  "rclone_runtime": {
    "binary_sha256": "fc4285400de22322708c088b995459ac18fcfa1b8c53dd7b3bc80eb2d1ba50dd",
    "build_toolchain": "go1.27.4",
    "source_equivalence": "unverified",
    "vcs_modified": "true",
    "vcs_revision": "ddd4d031cbf5c0eefec31e51b7f1906e35a4acd0",
    "version": "rclone v1.75.4-homecloud.2"
  },
  "runner_toolchain": "go1.27.4",
  "schema_version": 1,
  "teldrive-enchanced": {
    "checkout_dirty": true,
    "checkout_sha": "1b69a80f90f159d2c110c0b37106d44652067ac1"
  },
  "teldrive_runtime": {
    "image_id": "sha256:aeb7071a049882720e4cb6db10c3b48309d082dc0be03cd5fbc8cbd429947f44",
    "repo_digests": [
      "sha256:aeb7071a049882720e4cb6db10c3b48309d082dc0be03cd5fbc8cbd429947f44"
    ],
    "revision_label": "876f5a22cf03bacf4e694302182137de69d46c9f",
    "runtime_binary_sha256": "2f755a9c234d0c6dfb4cea8b62e4c5081ff2527d7caf5ac8929b6087623f0461",
    "version_label": "2.0.12"
  }
}
```

## Дополнительные read-only наблюдения

- На filesystem рабочего checkout `df -B1` показал 2176364470272 bytes доступного места. Это не аттестация свободного места production cache.
- По argv работающего systemd MainPID: VFS full; cache max-size 600G; max-age 5000h; min-free-space 50G; read-chunk-size 4M; read-chunk-streams 4; read-ahead 128M; buffer 16M; write-back 24h; directory-cache 1000h; poll 1m; connect timeout 10s; idle timeout 1m. Значения прочитаны по allowlist, полные argv и личные пути не сохранены.
- Это частичный effective-config receipt. Backend options, environment overrides и все service-side overrides не аттестованы; верхнее `effective_config: unavailable` не означает отсутствие настроек.
- Docker daemon доступен. В Plex-контейнере существует Plex Transcoder; его version output содержит `--disable-ffprobe`. Standalone ffprobe/ffmpeg на PATH не обнаружены. Distroless TelDrive не содержит `sh`; безопасная попытка поиска codec tool через shell не выполнилась, сервис не запускался повторно.
- Node v24.22.3 и Bun 1.4.4 доступны. После отдельного разрешения пользователя выполнен frozen UI install с отключёнными lifecycle scripts: 418 packages, Playwright 1.64.1. Его полный Chromium 156.0.8078.4 и FFmpeg 1013 установлены в собственный private directory, без системных dependencies и без изменения чужих browser caches.
- Выборочные SQLite metadata существующего Plex прочитаны с `mode=ro`; private media/part mapping сохранён вне checkout с mode 0600. Названия, пути, session data и токены не публикуются. Полные фильмы не сканировались и не хешировались.
- Runtime image ID, repo digest и OCI label — отдельные признаки; label не считается checksum executable. Для TelDrive checksum получен чтением binary archive через `docker cp`, без записи бинарника в checkout и без запуска сервера.
- Origin/network counters, dirty-cache bytes и Windows runtime остаются unavailable/NOT-RUN. Их отсутствие блокирует соответствующие доказательства, а не превращает их в PASS.
- Запущена собственная offline-страница без Plex/network navigation. Закреплённый Chromium: requestVideoFrameCallback=true, H.264/AAC=probably, HEVC/AC-3/E-AC-3/TrueHD=пустая строка canPlayType. Browser version=156.0.8078.4. Закрытие этого idle owned browser заняло 28 ms; это не stop bound под live-нагрузкой.
- Отдельный owned экземпляр существующего Chrome for Testing 159.0.8154.6 дал такие же пустые codec capability results для HEVC/AC-3/E-AC-3/TrueHD. Пользовательские браузерные окна не закрывались. Это не actual-decoding proof и не подтверждение Plex Direct Play.
- Ранний поиск native Plex client и browser codec preflight относятся к отменённой клиентской ветке; они не обосновывают дальнейшие установки.
- Последнее уточнение пользователя заменяет прежний выбор API-controlled real playback: только существующий Plex/API, реальные просмотры можно проверить вручную позже. До этого decoder/frame/overlap evidence — manual NOT-RUN.
- Read-only Plex API доступен из network namespace существующего контейнера: /identity сообщает 1.43.5.11079-b3b13e506, /clients — 0, /status/sessions — 0 в момент наблюдения. Host loopback порт 32400 не опубликован. Токен передавался через stdin curl config и память, не argv/Markdown; play/control endpoints не вызывались.
- Хост работает в tty, DISPLAY/WAYLAND отсутствуют. Подготовка отдельной GUI/rendering среды отменена пользователем; это больше не задача и не необходимое условие API-диагностики.
- Изолированный тестовый Plex HTPC-клиент был загружен и собран, но финальный offline запуск завершился exit 139 до окна; login и media playback не выполнялись. После отмены удалены один оставшийся owned контейнер, один owned клиентский image, private prototype и private browser artifacts. Production Plex не менялся; shared Docker base/build cache не очищался. Frozen UI dependencies оставлены.
