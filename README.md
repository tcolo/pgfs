# pgfs

**A versioned, transactional filesystem stored in plain PostgreSQL. Written in Go.**

pgfs mounts a PostgreSQL database with FUSE. You can work with it using `ls`, `cat`,
`grep`, `sed`, `git`, editors and agents, and every change is versioned inside the
database. Ordinary tables show up as directories of JSON rows, and the path you open
is turned into a single SQL query.

It covers the same ground as [TigerFS](https://github.com/timescale/tigerfs), but it
is an independent implementation with a different design (see
[Design](#design-and-how-it-differs-from-tigerfs)). History, undo and savepoints use
**plain PostgreSQL only**: PL/pgSQL triggers and ordinary tables, with no TimescaleDB
and no other extension.

```text
$ pgfs mount "postgres://me@db/app" ~/db &
$ cd ~/db
$ echo "# plan" > plan.md && mkdir notes && mv plan.md notes/
$ ls .history/notes/plan.md/
20261212T164105.423283Z-v1  20261212T164105.424407Z-v2
$ mkdir .savepoints/before-refactor
$ rm -r notes
$ cat .undo/before-refactor          # preview
$ echo apply > .undo/before-refactor # notes/ is back
$ cat ~/db/.tables/public/customers/.by/city/Vienna/.order/-created/.first/10/.export.csv
```

## Features

* **Files, directories and symlinks** stored in one table (`pgfs.node`). Supports
  rename (including over existing files, plus `RENAME_NOREPLACE`), chmod and chown,
  truncate, append, random-access writes, xattr-less tools (`sed -i`, `cp -a`), and
  editor save-via-rename.
* **Atomic writes.** An open file is buffered and committed in **one transaction** on
  `close`/`fsync`. Other processes see either the old content or the new content,
  never a partial write. A stress test checks this.
* **Versioned history.** An `AFTER` trigger snapshots the previous state of a row on
  every change, so `UPDATE pgfs.node ...` run directly in SQL is versioned too.
  History follows a file across renames and is still reachable under old names.
* **Operation log** (`/.log`) with user, time, path, old path, and before/after
  content for each operation.
* **Savepoints** (`mkdir .savepoints/<name>`), plus automatic savepoints after an
  idle gap (default 30 minutes).
* **Undo** to any savepoint or log id (`/.undo`), with a preview first. An undo is
  itself logged, so you can undo it.
* **Data-first access** to every readable table and view under `/.tables`. Segments
  like `.by/`, `.filter/`, `.order/`, `.first/`, `.last/` and `.columns/` chain
  together and become one parameterised SQL statement. Results can be exported as
  JSON, CSV or TSV. Rows can be upserted by writing JSON files, bulk-imported from
  JSON or CSV, or deleted with `rm`.
* **macOS support without a kernel extension.** On macOS, `pgfs mount` starts a
  built-in NFSv3 server on localhost and mounts it with the system's own
  `mount_nfs`, the same approach TigerFS uses. Users with macFUSE can choose FUSE
  instead with `--backend fuse`.
* **CLI** for `init`, `mount`, `log`, `savepoint(s)`, `undo` and `prune`.
* **Tested** against a real PostgreSQL and a real FUSE mount (including git, executing
  binaries from the mount, a 4 MiB streamed write, and concurrent readers and
  writers), and the tests pass with the race detector on.

## Install

Requirements: Go 1.22+ and PostgreSQL 12+ (pgfs uses generated columns), plus:

* **Linux:** FUSE (`fusermount`/`fusermount3`, from the `fuse3` package).
* **macOS:** Go 1.24 or newer (current macOS refuses binaries built by older Go
  versions with `dyld: missing LC_UUID load command`), and nothing else. The NFS client ships with macOS. macFUSE is optional and
  only needed for `--backend fuse`.

```sh
git clone https://github.com/tcolo/pgfs && cd pgfs
go mod tidy          # fetches golang.org/x/sys and completes go.sum
make build           # -> bin/pgfs
```

Cross-compile release binaries with `make dist`, which builds
`bin/pgfs-{linux,darwin}-{amd64,arm64}`.

### macOS

```sh
brew install go postgresql@16        # if you don't have them
make build
mkdir -p ~/pgfs
bin/pgfs mount "postgres://localhost/mydb?sslmode=disable" ~/pgfs
# -> pgfs: mounted schema "pgfs" at /Users/you/pgfs via NFS on 127.0.0.1:52144
open ~/pgfs                           # browse it in Finder
```

Behind the scenes, pgfs runs:

```sh
/sbin/mount_nfs -o vers=3,tcp,port=<p>,mountport=<p>,locallocks,noresvport,soft,intr,\
  timeo=50,retrans=4,rsize=1048576,wsize=1048576,actimeo=1,nonegnamecache,nfc 127.0.0.1:/ ~/pgfs
```

This needs no `sudo`, as long as you own the mount point. Press Ctrl-C to unmount;
pending writes are committed first. If you eject the volume in Finder or run
`umount`, pgfs notices and exits. To mount by hand, use `--no-mount`, which only
starts the server and prints the mount command. The server listens only on
`127.0.0.1`.

How the NFS backend behaves:

* **Batched, atomic commits.** NFS has no open or close, so the many WRITE calls for
  one file are collected in memory. They are committed as **one transaction and one
  version** after the file has been idle for `--nfs-flush` (500 ms by default), or
  when the file is renamed, listed or unmounted. Your Mac sees its own writes
  immediately. Other clients and SQL see the file switch from the old version to the
  new one at commit time.
* **Finder metadata stays out of the database.** `.DS_Store`, `._*` (AppleDouble),
  `.Spotlight-V100`, `.Trashes` and `.fseventsd` are kept in memory instead of being
  versioned in PostgreSQL. Use `--store-macos-metadata` to store them anyway.
* **Unicode file names.** Names are normalised to NFC (the `nfc` mount option), so a
  file created on macOS has the same name in SQL and on Linux.
* **Ownership.** New files belong to the user running `pgfs`.

## Usage

```sh
export PGFS_DSN="postgres://user@localhost/mydb?sslmode=disable"

pgfs init                      # optional: mount installs the schema too
pgfs mount ~/db                # Ctrl-C or `fusermount -u ~/db` to stop
pgfs log -n 20
pgfs savepoint release-1
pgfs savepoints
pgfs undo release-1            # preview
pgfs undo release-1 --apply
pgfs prune --older-than 720h   # drop history older than 30 days
```

Mount flags (each one can also be set as `PGFS_<FLAG>`, for example
`PGFS_AUTO_SAVEPOINT=10m`):

| flag | default | meaning |
|---|---|---|
| `--backend` | `nfs` on macOS, `fuse` elsewhere | `fuse`, or `nfs` (built-in NFSv3 server plus automatic `mount_nfs` / `mount -t nfs`) |
| `--schema` | `pgfs` | schema that holds the filesystem; use several schemas for several independent filesystems in one database |
| `--user` | OS user | name recorded in the operation log |
| `--auto-savepoint` | `30m` | create `auto-<time>` after this much idle time (`0` = off) |
| `--cache` | `1s` | kernel attribute/entry cache (`0` = always ask PostgreSQL; best when other clients write via SQL) |
| `--page-cache` | off | let readers use the kernel page cache (faster, but a read that races a write may mix versions) |
| `--no-tables` | off | hide `/.tables` |
| `--read-only` | off | mount read-only |
| `--allow-other` | off | allow other users (needs `user_allow_other` in `/etc/fuse.conf`) |
| `--debug` | off | log every FUSE request |
| `--nfs-flush` | `500ms` | NFS: commit a file after this much write inactivity |
| `--nfs-addr` | `127.0.0.1:0` | NFS: listen address (port 0 picks a free port) |
| `--no-mount` | off | NFS: only serve, and print the mount command |
| `--store-macos-metadata` | off | NFS: store `.DS_Store` and `._*` files in PostgreSQL |

## The namespace

```text
/                        your files and directories (pgfs.node)
/.history/<path>/        one read-only file per past version: <mtime>-v<id>
/.log/<id>-<op>/         info, before, after   (the last 1000 operations)
/.savepoints/<name>/     info                  mkdir = create, rmdir = delete
/.undo/<target>          read = preview, write "apply" = undo
                         <target> is a savepoint name, log-<id>, or log-0 (= everything)
/.tables/<schema>/<table>/  data-first access (below)
```

These five names are reserved at the root. Everything else is ordinary files.

### Data-first: `/.tables`

```text
.tables/<schema>/<table>/
    <key>.json                      one row: cat, write (upsert), rm
    .by/<col>/<value>/              WHERE col = value      (ls .by/<col>/ lists values)
    .filter/<col>/<op>/<value>/     op: eq ne lt le gt ge like ilike
    .order/<col>/   .order/-<col>/  ORDER BY (asc / desc)
    .first/<n>/     .last/<n>/      LIMIT
    .columns/<a,b,c>/               projection
    .export.json .export.csv .export.tsv
    .import.json .import.csv .import.tsv    (write to upsert rows)
    .count  .info
```

Segments can be chained in any order, and the whole chain becomes **one** SQL
statement:

```sh
cat .tables/sales/orders/.by/status/open/.filter/total/gt/100/.order/-created/.first/20/.columns/id,total/.export.csv
echo '{"status":"shipped"}' > .tables/sales/orders/1042.json     # partial update
printf 'id,name\n7,Ada\n' > .tables/public/people/.import.csv
rm .tables/public/people/7.json
```

* Row files exist only for tables with a single-column primary key. Other tables and
  views can be queried through `.export.*` and `.count`.
* A key containing `/` or `%`, or starting with `.`, is percent-encoded in its file
  name (`a/1` becomes `a%2F1.json`).
* Writing to `<key>.json` updates only the columns present in the JSON. If no row
  matches, it inserts one. A key in the body that differs from the file name is
  rejected (`EINVAL`).
* Identifiers are checked against the catalog and quoted. Values are always bound as
  parameters and cast to the column type, so a path cannot inject SQL.
* The pgfs schema itself is hidden from `/.tables`. Everything else follows the
  database role's own privileges.

### History, log, savepoints, undo

* A **version** is the state of a file *before* a change, named by the time that
  content was written. `cp .history/notes/a.md/<version> notes/a.md` restores one
  file, and that restore is a normal, logged write.
* `/.log/<id>-<op>/before` and `after` show the content around each operation.
  Operations are `create`, `mkdir`, `symlink`, `write`, `rename`, `chmod`, `chown`
  and `delete`.
* **Undo** reverts every operation after the target, newest first, inside one
  transaction (with deferred constraints, so name swaps work). Each revert is logged
  with `undo_of`, so an undo can itself be undone (`pgfs undo log-<id before the undo> --apply`).
* `pgfs prune` deletes old log entries, versions and savepoints. Undo cannot go back
  past a pruned point.

## Design, and how it differs from TigerFS

I analysed TigerFS's documentation for its feature set. None of its code is used
here. The main choices:

| | pgfs |
|---|---|
| Storage | One adjacency-list table `node(id, parent_id, name, kind, mode, uid, gid, content bytea, target, size, mtime, ctime)`. Path resolution is a single recursive CTE. |
| History | `AFTER INSERT/UPDATE/DELETE` trigger writes the old row to `node_version` and a row to `oplog`. Because this happens in the database, SQL clients and other mounts are versioned too. Timestamp-only updates are ignored. |
| Undo | One PL/pgSQL function `undo_to(log_id)` that replays the oplog backwards from the stored snapshots. |
| Savepoints | Rows pointing at an oplog id. The automatic ones come from `autosave(gap)`, which runs at the start of each write transaction. |
| Writes | Whole-file copy-on-write, one transaction per close/fsync. Simple and atomic, but each change stores a full copy of the file (see Limitations). |
| Consistency | Each `open()` reads a snapshot. Writers and (by default) readers bypass the kernel page cache, so concurrent opens never see mixed versions. On Linux, `open(O_TRUNC)` arrives as open + truncate without a handle, so pgfs attaches that truncate to the new handle. This keeps truncate-and-rewrite atomic. |
| Layering | `internal/store` (all SQL) → `internal/vfs` (path semantics and virtual directories; testable without FUSE) → `internal/fusefs` (go-fuse adapter) **or** `internal/nfsfs` (go-billy adapter served by go-nfs, with a write-back stager) → `cmd/pgfs`. |
| macOS | An NFSv3 server, like TigerFS uses, so no kernel extension is needed. go-nfs answers every WRITE as stable, so pgfs batches writes per file and commits them when the file goes idle. That keeps it at one version per save instead of one per 1 MiB chunk. |
| Dependencies | `github.com/hanwen/go-fuse/v2`, `github.com/willscott/go-nfs` (+ go-billy), `github.com/lib/pq`. |

Things TigerFS has that pgfs does not (yet): markdown
workspaces with frontmatter mapped to columns, staged DDL (`.create/`, `.modify/`),
Tiger Cloud/Ghost integration, forking, YAML output, and undo filtered by user.

## Schema

`pgfs init` creates the following in the chosen schema: the tables `node`,
`node_version`, `oplog` and `savepoint`; the functions `node_path(id)`,
`join_path`, `track()` (the trigger), `autosave(interval)` and `undo_to(bigint)`.
Install is idempotent and protected by an advisory lock. Some SQL you can run
directly:

```sql
select pgfs.node_path(id), size, mtime from pgfs.node where kind = 'f' order by mtime desc limit 10;
select * from pgfs.oplog order by id desc limit 20;
select pgfs.undo_to(42);                   -- same as: pgfs undo log-42 --apply
```

## Limitations

* Every version is a full copy of the file, and file contents are `bytea`, which caps
  a file at 1 GB. pgfs suits documents, configs, code and agent workspaces, not
  large media. Use `prune` to bound how much history is kept.
* An open file is held in memory until it is closed.
* No hard links and no extended attributes (both report "not supported", which most
  tools accept). `st_nlink` is always 1 for files.
* Without `--page-cache`, reads skip the kernel cache, so `mmap(MAP_SHARED)` of files
  on the mount is not available on older kernels. Private mappings work, so
  executables run.
* Changes made by other clients become visible after `--cache` expires (1 s by
  default).
* **NFS backend:**
  * Writes are acknowledged before they are committed. If pgfs is killed with
    SIGKILL, the last `--nfs-flush` worth of writes is lost (Ctrl-C and unmount
    commit everything).
  * A write the database rejects (for example a malformed row in `.tables`, or a
    word other than `apply` in `.undo`) is logged by pgfs, but the NFS client
    already reported success.
  * Removing a non-empty directory reports a generic I/O error instead of "not
    empty".
  * On Linux, `--backend nfs` needs root and `nfs-common`.
* The macOS backend is unit- and integration-tested with a real NFS client library
  over TCP, and cross-compiled for macOS. Finder behaviour has not been tried on a
  real Mac yet; please report issues.
* Undo assumes the oplog is linear. Concurrent writers are fine, but undo replays
  everything after the target, whoever made it.

## Development

```sh
createdb pgfs_test
export PGFS_TEST_DSN="host=/tmp user=postgres dbname=pgfs_test sslmode=disable"
make test        # runs against PostgreSQL; FUSE tests mount for real (skipped without /dev/fuse);
                 # NFS tests drive the server with a real NFS client over TCP
make race
```

Each test creates and drops its own schema.

## License

MIT, see [LICENSE](LICENSE).
