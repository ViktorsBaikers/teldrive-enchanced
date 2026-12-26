# Teldrive

Telegram-backed file storage with a web interface, an HTTP API, and rclone integration.

This is a fork of [tgdrive/teldrive](https://github.com/tgdrive/teldrive). It belongs together with [rclone-enchanced](https://github.com/ViktorsBaikers/rclone-enchanced): install both, the server first.

[![Join Discord](https://img.shields.io/badge/Discord-Join%20the%20community-5865F2?logo=discord&logoColor=white)](https://discord.gg/8QAeCvTK7G)

## Install

Teldrive requires PostgreSQL and a Telegram account. Each [release](https://github.com/ViktorsBaikers/teldrive-enchanced/releases) has binaries and a container image. The fork counts its own versions, starting with 1.0.0, which contains upstream 2.0.20:

```bash
docker pull ghcr.io/viktorsbaikers/teldrive-enchanced:latest
```

The image tag `:main` is the current state of the branch `main`. To publish a version, create a release with a new tag such as `v1.0.0` on the branch `main`; the files and the image follow after the tests.

- [Docker or Podman](docs/content/docs/installation/containers.mdx)
- [Linux and Windows binaries](docs/content/docs/installation/binary.mdx)
- [Nix, NixOS, and Home Manager](docs/content/docs/installation/nix.mdx)
- [Build from source](docs/content/docs/installation/from-source.mdx)

Read [Upgrading](docs/content/docs/deployment/upgrading.mdx) before you replace an older version. The other pages are in [docs/content/docs](docs/content/docs).

## Data safety

Follow Telegram's terms and API limits. Accounts and stored files can become unavailable; keep independent backups. Back up database credentials, signing keys, and encryption keys before upgrading.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Supported development commands are in `justfile`.

## Donate

If you find Teldrive useful, consider a [PayPal donation](https://paypal.me/redux234).
