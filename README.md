# teldrive-enchanced

[![Release](https://img.shields.io/github/v/release/ViktorsBaikers/teldrive-enchanced)](https://github.com/ViktorsBaikers/teldrive-enchanced/releases/latest)
[![Build](https://github.com/ViktorsBaikers/teldrive-enchanced/actions/workflows/release.yml/badge.svg?branch=main)](https://github.com/ViktorsBaikers/teldrive-enchanced/actions/workflows/release.yml)

Teldrive stores your files in Telegram and gives you a web interface, an HTTP API and an rclone backend to reach them. PostgreSQL holds the folder tree.

This is a fork of [tgdrive/teldrive](https://github.com/tgdrive/teldrive). It was made for a media library that Plex reads through an rclone mount, so most of the work went into steady playback, uploads that survive a restart, and errors that say what is wrong.

Use it with [rclone-enchanced](https://github.com/ViktorsBaikers/rclone-enchanced). Install the server first: that rclone cannot upload to the original Teldrive 2.0.20.

- [Compared with the original](#compared-with-the-original)
- [Quick start](#quick-start)
- [Other ways to install](#other-ways-to-install)
- [Upgrade from the original](#upgrade-from-the-original)
- [Documentation](#documentation)
- [Back up your keys and database](#back-up-your-keys-and-database)

## Compared with the original

Speed and playback depend on both programs, so we tested them in pairs: Teldrive 2.0.20 with tgdrive's rclone 1.76.1, and this fork with rclone-enchanced. All tests ran on one Linux machine in December 2026, with 16 bots and real Telegram unless the row says otherwise.

| Test | Original | Fork |
| --- | --- | --- |
| One reader at full speed, median | 65 and 74 MB/s | 157 MB/s [^2] |
| Seconds in which that reader received nothing | 43 of 300 and 50 of 600 | 0 of 59 [^2] |
| Flood waits (Telegram tells a bot to pause) during that read | 402 and 450 | 0 [^2] |
| Four viewers while a program keeps asking for four lost files, 8 minutes [^1] | each viewer stopped for 301 to 396 s | no stop |
| Another film starts while 16 lost files are being read (local emulator) [^1] | 0 of 6 runs | 6 of 6 runs |
| First 300 MB of two 80 Mbit/s films [^1] | 6 and 9 s | 3 and 3 s |
| Walk through 8,300 folders while four people watch [^1] | 183 s | 22 s |
| Upload of 5.4 GB while four people watch | 63 s | 41 s |
| One film without Telegram's limits (local emulator) [^1] | 116 MB/s | 112 MB/s |

The fork did better in eight of the nine tests and the original in one. Most rows are a single run, and the original was read at full speed twice. Your line, your bots and Telegram decide what you get.

A lost file is one whose message no longer exists in Telegram.

[^1]: The fork was tested with a build from 25 December 2026. The rows without a note were measured on the code of 1.0.0.
[^2]: Version 1.0.1, one minute. It sends fewer requests through each bot than 1.0.0, so that Telegram refuses none. 1.0.0 reached 191 MB/s in an earlier test and 118 MB/s on the day of this one.

### Differences in behaviour

| | Original | Fork 1.0.0 |
| --- | --- | --- |
| Reading a lost file | 502, and rclone keeps trying | 410 `content_unavailable`, and the read ends |
| Lost files, bot errors and failed tasks on one page | no | yes, with the reason and the next step |
| Set up one bot again without the others | no | yes |
| Downloads over Telegram's media servers | no | yes, on by default |
| Clean-up of orphaned messages | runs through | stops with a warning when it finds unusually many |
| Unknown key in the configuration file | ignored | the server does not start and names the key |
| Update from the web page | since 2.0.21 | no, install a [release](https://github.com/ViktorsBaikers/teldrive-enchanced/releases) |
| Korean interface | since 2.0.21 | no |

Version 1.0.0 contains Teldrive 2.0.20. It also has the database, search and folder size changes of 2.0.21.

## Quick start

You need Docker with Compose and a Telegram account.

1. Create a folder with random keys:

   ```bash
   mkdir teldrive && cd teldrive
   (umask 077; printf 'DB_PASSWORD=%s\nSIGNING_KEY=%s\nDATA_KEY=%s\n' \
     "$(openssl rand -hex 32)" "$(openssl rand -hex 32)" "$(openssl rand -base64 32)" > .env)
   ```

2. Save this as `compose.yaml` in the same folder:

   ```yaml
   services:
     postgres:
       image: postgres:18-alpine
       restart: unless-stopped
       environment:
         POSTGRES_DB: teldrive
         POSTGRES_USER: teldrive
         POSTGRES_PASSWORD: ${DB_PASSWORD}
       volumes:
         - ./postgres-data:/var/lib/postgresql
       healthcheck:
         test: ["CMD-SHELL", "pg_isready -U teldrive -d teldrive"]
         interval: 5s
         timeout: 5s
         retries: 10

     teldrive:
       image: ghcr.io/viktorsbaikers/teldrive-enchanced:1
       restart: unless-stopped
       stop_grace_period: 20s
       depends_on:
         postgres:
           condition: service_healthy
       ports:
         - "127.0.0.1:8080:8080"
       environment:
         TELDRIVE_HTTP_ADDRESS: "0.0.0.0:8080"
         TELDRIVE_DATABASE_URL: "postgres://teldrive:${DB_PASSWORD}@postgres:5432/teldrive?sslmode=disable"
         TELDRIVE_SECURITY_SIGNING_KEY: ${SIGNING_KEY}
         TELDRIVE_SECURITY_DATA_KEY: ${DATA_KEY}
   ```

3. Start it and open <http://127.0.0.1:8080>:

   ```bash
   docker compose up -d
   ```

Then follow [First login](docs/content/docs/getting-started/first-login.mdx). For access from other machines, put an [HTTPS proxy](docs/content/docs/deployment/reverse-proxy.mdx) in front.

One account works, but Telegram limits each account and bot separately. For large libraries [add bots](docs/content/docs/using/bots.mdx) and set `telegram.download-bots`; the default `0` reads with your own account. The speeds above need bots.

## Other ways to install

On Linux, this script checks the checksum of the latest release and puts `teldrive` into `~/.local/bin`:

```bash
curl -fsSLO https://raw.githubusercontent.com/ViktorsBaikers/teldrive-enchanced/main/docs/public/install.sh
bash install.sh
```

[Releases](https://github.com/ViktorsBaikers/teldrive-enchanced/releases) have archives for Linux, Windows and macOS. There are also instructions for [Windows and manual installation](docs/content/docs/installation/binary.mdx), [Podman and other container setups](docs/content/docs/installation/containers.mdx), [Nix and NixOS](docs/content/docs/installation/nix.mdx), and [building from source](docs/content/docs/installation/from-source.mdx).

Image tags: `:1.0.0` is one version, `:1` follows updates within version 1, `:latest` is the newest release, and `:main` is the unreleased state of the branch.

1.0.0 has been run on Linux amd64. The Windows, macOS and ARM builds have not been tried yet.

## Upgrade from the original

1. Back up PostgreSQL and your configuration, including the keys.
2. Stop rclone and the old Teldrive. Two versions must never run on one database at the same time.
3. Start this version. It changes the database when it starts.
4. Install [rclone-enchanced](https://github.com/ViktorsBaikers/rclone-enchanced) and start your mounts again.

Read [Upgrading](docs/content/docs/deployment/upgrading.mdx) first. It also explains the way back.

## Documentation

- [Configuration](docs/content/docs/configuration/overview.mdx) and the [list of all settings](docs/content/docs/configuration/reference.mdx)
- [Set up rclone](docs/content/docs/rclone/setup.mdx) and [tune a mount](docs/content/docs/rclone/mounting-and-performance.mdx)
- [Run it in production](docs/content/docs/deployment/production.mdx)
- [Problems page](docs/content/docs/using/problems.mdx) and [troubleshooting](docs/content/docs/operations/troubleshooting.mdx)
- [Architecture](docs/content/docs/advanced/architecture.mdx)

## Back up your keys and database

Without the database nobody can tell which Telegram messages belong to which file. Without the keys in `.env` the saved Telegram logins cannot be read, and encrypted files need their encryption keys as well. [Back up](docs/content/docs/deployment/backup-and-restore.mdx) both, and keep the copy on another machine.

Telegram can limit or close an account, and the files go with it. Keep a second copy of anything you cannot replace, and follow Telegram's terms.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) explains the setup, and `just --list` shows the development commands. Pull requests run the full test suite.

To publish a version, create a release with a new tag such as `v1.0.1` on `main`. The tests run, then the files and the image are added.

## Credits and licence

Teldrive is written by [divyam234 and contributors](https://github.com/tgdrive/teldrive/graphs/contributors). You can support the original project with a [PayPal donation](https://paypal.me/redux234) or join its [Discord](https://discord.gg/8QAeCvTK7G).

Neither this repository nor the original has a licence file.
