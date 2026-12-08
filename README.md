# Pingmon

Lightweight Go + SQLite ICMP ping monitor with an embedded web dashboard (`https://ping.strbagus.com`).

## Features

- Periodic ICMP ping checks across configured targets (`TARGETS`)
- SQLite storage (`modernc.org/sqlite`) with automatic retention pruning
- Outage tracking for both unreachable (`0` replies) and missing-sample (`no_data`) gaps
- Interactive Availability, Latency, and Packet Loss charts + Outage Log
- Single static Go binary with embedded HTML/SVG assets

## Configuration (`.env`)

| Variable | Description | Example |
| --- | --- | --- |
| `TARGETS` | Comma-separated `name=ip` list | `router=192.168.99.1` |
| `PING_COUNT` | Packets per check | `5` |
| `PING_INTERVAL` | Check interval (duration) | `60s` |
| `RETENTION` | Data retention window | `720h` |
| `DB_PATH` | SQLite database path | `/data/pingmon.db` |
| `PORT` | HTTP listen port | `8080` |
| `TZ` | Container timezone | `Asia/Jakarta` |

## Build & Deploy

```bash
make build   # Build and push image to registry.strbagus.com
make deploy  # Build, push, and deploy Docker Swarm stack
```
