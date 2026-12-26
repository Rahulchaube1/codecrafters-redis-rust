# CodeCrafters Redis (Rust — Zero Dependencies)

A clean, modular, zero-dependency Redis server implementation in pure Rust (`std` only) designed to pass the CodeCrafters **Build your own Redis** challenge and its extensions with high throughput and low latency.

## Architecture

| Module | Responsibility |
| --- | --- |
| `src/main.rs` | Thin entry point: parses CLI flags (`--port`, `--replicaof`, `--dir`, `--dbfilename`) and launches the server |
| `src/config.rs` | CLI flag parsing, server role (`Master` / `Slave`), replication ID, and RDB path resolution |
| `src/resp.rs` | Binary-safe RESP2 parser & encoder with exact wire-byte accounting and RDB payload reader |
| `src/storage.rs` | Thread-safe in-memory store: Strings + ms TTL, Lists + FIFO `BLPOP`, Streams + `XREAD BLOCK`, Sorted Sets (`BTreeSet` + `HashMap`), and Pub/Sub broker |
| `src/rdb.rs` | Binary RDB snapshot parser (`REDIS0011`, aux fields, DB selector, `0xFC`/`0xFD` expiry, special int encodings) and canonical empty RDB |
| `src/command.rs` | Command dispatcher and handlers for Core, Lists, Streams, Replication, Pub/Sub, Sorted Sets, Geospatial, and ACL |
| `src/geo.rs` | 52-bit Redis Geohash encoding/decoding and Haversine great-circle distance (`GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH`) |
| `src/acl.rs` | Zero-dependency SHA-256 and thread-safe ACL user/password manager (`ACL WHOAMI`/`GETUSER`/`SETUSER`, `AUTH`, `NOAUTH`) |
| `src/replication.rs` | Master-side replica registry, command propagation, `WAIT` / `REPLCONF GETACK`, and replica handshake/sync loop |
| `src/server.rs` | Multi-threaded `TCP_NODELAY` server supporting normal mode, `MULTI`/`EXEC`/`DISCARD`, Pub/Sub subscribed mode, and replica stream promotion |

## Build & Run

```sh
# Run via the CodeCrafters entry point
./your_program.sh --port 6379

# Run as a replica
./your_program.sh --port 6380 --replicaof "localhost 6379"

# Load an existing RDB file
./your_program.sh --dir /tmp/redis-files --dbfilename dump.rdb
```

## Testing

```sh
cargo test
```
