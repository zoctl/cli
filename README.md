# zoctl

The command line for the [zoctl console](https://app.zoctl.com). It signs a
terminal in to your account, shows your organization's moves, and runs a
move's data sync and DNS cutover on your own machine with your own keys.

## Install

Linux or macOS, amd64 or arm64:

```sh
curl -fsSL https://raw.githubusercontent.com/zoctl/cli/main/install.sh | sh
```

It checks the binary against `checksums.txt` and puts it in `~/.local/bin`.
Set `ZOCTL_VERSION` or `ZOCTL_INSTALL_DIR` on the `sh` to change either.
The [Windows build](https://github.com/zoctl/cli/releases) can read the
console. Use Linux or macOS for workspace locks, sync, cutover and drills.

From source:

```sh
go install github.com/zoctl/cli/cmd/zoctl@latest
```

## Use

```sh
zoctl login        # type the printed code at app.zoctl.com/cli
zoctl moves        # every move, the ones needing attention first
zoctl move ID      # one move in full; the first few characters of ID do
zoctl help         # every command and flag
```

The terminal's session only reads. It can't change the team, read a cloud
account, or plan or approve a run: those take your passkey in the console. It
lasts 30 days, or until a week unused, `zoctl logout` or a role change.

## Sync and cutover

`zoctl sync` copies a move's databases and buckets to the target and keeps
them caught up. `zoctl cutover` points DNS at the target once they have. Both
read keys from `SOURCE_*` and `TARGET_*` variables, print a plan and a digest,
and change nothing until you type the digest back. Nothing they copy goes
through zoctl.

- Postgres: logical replication. The source needs `wal_level = logical`, a
  publication and a `pgoutput` slot. Make sure the target doesn't log
  statements: `CREATE SUBSCRIPTION` holds the source's password.
- MySQL 5.7.20 or later, MariaDB 11.1 or later: `binlog_format = ROW`,
  `binlog_row_image = FULL`, and a primary key on every table.
- Redis: every key, with `DUMP` and `RESTORE`. No cluster.
- Buckets: S3 and S3-compatible, Cloud Storage, Azure Blob.

Database URLs have to use TLS: `sslmode=require` or stricter, `tls=true`,
`rediss://`.

Use `zoctl validate -move move.json` before connecting. Keep the original
file and workspace through the return window. A return requires verified
data. MySQL and Redis have no reverse sync. A reverse bucket sync retains
objects deleted on the target.

It's tested against fakes and two local Postgres 17 servers only. MySQL and
Redis haven't met a real server.

## Documentation

| Guide | Covers |
| --- | --- |
| [Data and recovery](docs/recovery.md) | Move files, return checks, standby schedules, restore drills and local reports |

## Development

```sh
make check
```

## Security

See [SECURITY.md](SECURITY.md) for private reporting and what to leave out
of a report.

## License

MIT, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
