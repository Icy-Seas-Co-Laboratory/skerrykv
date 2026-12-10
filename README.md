# SkerryKV

<img src="docs/logo.png" alt="SkerryKV logo: islands and a key" width="180">

SkerryKV is a Rust service for storing immutable binary objects by their BLAKE3 hash. It stores payloads in append-only segment files and uses a local index to find them. Use it for write-once/read-many archives and small binary datasets without a separate database.

- **Content-addressed:** uploading the same bytes returns the same hash and deduplicates the object.
- **Durable writes:** a successful PUT is synchronized before it is acknowledged, subject to the filesystem and device honoring synchronization.
- **Local and self-contained:** run a native executable or Docker container; access objects through HTTP or MCP.
- **Operable:** inspect the service with a terminal dashboard, verify stored data, and reclaim space with maintenance commands.

SkerryKV uses a single storage volume and does not provide replication. See [durability and current limits](docs/OPERATIONS.md#durability-assumptions-and-current-limits) before choosing it for a workload.

## Get started

Download the archive for your platform from [GitHub Releases](https://github.com/Icy-Seas-Co-Laboratory/skerrykv/releases/latest), verify its checksum, and put the `skerry` executable on your PATH. See [installation instructions](docs/RELEASES.md) for Linux, macOS, and Windows. Alternatively, [build from source](#build-from-source) or use [Docker](#docker).

Create a store and start the service in a terminal:

```sh
skerry init --path ./archive
skerry serve --config ./archive/config.toml
```

In another terminal, upload a file and retrieve it using the hash returned by the PUT:

```sh
printf 'example binary payload' > example.bin
curl -sS -H 'Content-Type: application/octet-stream' \
  --data-binary @example.bin -X PUT http://127.0.0.1:7788/v1/objects
# {"hash":"<64 hex characters>","duplicate":false}

# Replace HASH with the hash from the response.
curl -f http://127.0.0.1:7788/v1/objects/HASH -o recovered.bin
```

The default listener is `127.0.0.1:7788`. Run `skerry status` to inspect the service, `skerry tui --connect http://127.0.0.1:7788` to open the dashboard, and `skerry stop` or press Ctrl+C in the service terminal to shut it down. Run `skerry --help` for all commands.

## Docker

Docker Compose builds the local image and keeps data in a named volume. A token is required because the container listens on a non-loopback address:

```sh
export SKERRY_TOKEN="$(openssl rand -hex 32)"
docker compose up -d --build
docker compose exec skerry skerry tui
docker compose down
```

Keep the token for authenticated requests and do not commit it. The default host port is bound to `127.0.0.1:7788`. See [container operation and authentication](docs/OPERATIONS.md#docker).

## HTTP and MCP

The HTTP API accepts raw binary objects at `PUT /v1/objects` and returns them at `GET /v1/objects/{hash}`. It also supports batch operations, status, metrics, and administrator-controlled deletion. See the [HTTP API reference](docs/OPERATIONS.md#http-api) and [batch protocol](docs/PROTOCOL.md).

MCP is available at `/mcp` on the default loopback service and is read-only by default. Connect a compatible client through `skerry mcp stdio`; see the [MCP guide](docs/MCP.md) for client configuration, permissions, and remote access.

## Documentation

| I want to… | Read |
|---|---|
| Configure or operate a service | [Operations reference](docs/OPERATIONS.md) and [example configuration](config.example.toml) |
| Delete objects, collect garbage, or upgrade a store | [Maintenance guide](docs/MAINTENANCE.md) |
| Verify or recover data | [Verification and status](docs/VERIFICATION.md) and [recovery and imports](docs/OPERATIONS.md#verification-recovery-and-imports) |
| Understand the design and on-disk format | [Architecture](ARCHITECTURE.md) and [disk format](docs/FORMAT.md) |
| Evaluate performance | [Benchmark guide](benchmarks/README.md), [results](docs/PERFORMANCE_UPGRADE_RESULTS.md), and [append-lane configuration](docs/MULTI_WRITER.md) |
| Review implementation evidence and limitations | [Acceptance evidence](docs/ACCEPTANCE.md) |

## Build from source

Install stable Rust 1.90 or newer, native C/C++ build tools, and CMake, then run:

```sh
cargo build --release --locked
./target/release/skerry --help
```

On Windows, use `target\release\skerry.exe`. For development startup scripts and validation commands, see the [operations reference](docs/OPERATIONS.md#development-and-native-startup).

## License

SkerryKV is available under the [MIT License](LICENSE).
