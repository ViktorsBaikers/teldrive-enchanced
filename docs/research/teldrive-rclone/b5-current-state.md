# B5 current-state attestation

Schema: b5-current-state-v1

## Effective configuration

| key | value | source |
| --- | --- | --- |
| vfs_read_ahead | 128M | argv |
| vfs_read_chunk_size | 4M | argv |
| vfs_read_chunk_streams | 4 | argv |
| buffer_size | 16M | argv |
| backend_chunk_size | 536870912 | operator |
| backend_upload_concurrency | 4 | operator |
| server_download_parallelism | 4 | operator |
| server_download_buffers | 32 | operator |
| server_client_pool | disabled | operator |
| server_disk_cache | disabled | config |

## Identity

| key | value |
| --- | --- |
| teldrive_checkout_revision | 1b69a80f90f159d2c110c0b37106d44652067ac1 |
| teldrive_checkout_dirty | true |
| rclone_checkout_revision | 70ab5e0e14fc98532a429d56dd8980738853fe63 |
| rclone_checkout_dirty | true |
| teldrive_image_digest | sha256:aeb7071a049882720e4cb6db10c3b48309d082dc0be03cd5fbc8cbd429947f44 |
| go_toolchain | go1.27.4 |
| rclone_version | v1.75.5-0.20261020134438-4539ab2ae0bb+dirty |
| rclone_sha256 | 76d2771fbe82eb7348f3b6bc1c151c9b890953aed7dd4bd04bf1ee83e181aa7a |

Availability: private numeric allowlist verified locally; production was not accessed, restarted, or changed.

body_sha256: b0c25e6dcff9400fc99274017c7ffdffe5436c906a17ea129febf9b0b3ec626b
