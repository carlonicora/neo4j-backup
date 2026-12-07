# neo4j-hot-backup

A Neo4j Community / DozerDB plugin that backs up a running database without stopping it, and
restores one database without stopping the server. It writes a standard `.dump` file that
`neo4j-admin database load` reads. Built for Neo4j 5.26.33 and 2026.10.2. Design:
[docs/superpowers/specs/2026-10-04-hot-backup-plugin-design.md](docs/superpowers/specs/2026-10-04-hot-backup-plugin-design.md).

## Install

1. Copy the jar matching your Neo4j version into `/plugins`: `neo4j-hot-backup-5.26.33.jar` for
   Neo4j 5.26.33 / DozerDB `5.26.33-1.2.1`, `neo4j-hot-backup-2026.10.2.jar` for Neo4j 2026.10.2 /
   DozerDB `2026.10.2-1.2.1`.
2. Set `server.backup.directory` in `neo4j.conf`, or `NEO4J_server_backup_directory` in Docker.
   Default: `backups` under the Neo4j home (`/var/lib/neo4j/backups` in Docker). The directory
   must exist and be writable by Neo4j.
3. Allow the procedures to use kernel internals: add `backup.*,restore.*` to
   `dbms.security.procedures.unrestricted` (Docker: `NEO4J_dbms_security_procedures_unrestricted`,
   comma-separated with APOC's entries, e.g. `apoc.*,backup.*,restore.*`). Without it Neo4j loads the
   jar but reports the procedures as unavailable.
4. Restart Neo4j.

## Procedures

All four are admin-only. The `backup.*` procedures run from a user database (e.g. `neo4j`);
`restore.database` runs from `system`.

```
CALL backup.database(name :: STRING)
  YIELD database, path, bytes, millis, status

CALL backup.databaseTo(name :: STRING, fileName :: STRING)
  YIELD database, path, bytes, millis, status

CALL backup.all()
  YIELD database, path, bytes, millis, status

CALL restore.database(name :: STRING, fileName :: STRING)
  YIELD database, path, bytes, millis, status
```

- `database`: database name.
- `path`: the file written, `<dir>/<database>-<yyyyMMdd-HHmmss>.dump` (for `backup.databaseTo`,
  `<dir>/<fileName>`).
- `bytes`: bytes written to the output, i.e. the compressed archive. For a regular file this equals
  the file size.
- `millis`: time taken.
- `status`: exactly one of `ok`, `skipped: not available`, `failed: <message>`. The last two
  have null `path`, `bytes` and `millis`.

`backup.all()` returns one row per database and never throws because one database failed or was
not started. The caller must check `status` on every row. `backup.database()` throws on a stopped,
unknown or failed database.

A second backup of the same database in the same second fails rather than overwrite the first.

### backup.databaseTo: fixed name, or streaming through a named pipe

`backup.databaseTo(name, fileName)` behaves like `backup.database` (one `ok` row, throws on
failure) but writes to `server.backup.directory/fileName`. `fileName` must be a plain file name:
empty, `.`, `..` or anything containing `/` or `\` is rejected before the database is touched.

- Target missing: a new regular file, as `backup.database` writes it (fsynced, deleted on failure).
- Target is an existing regular file: fails, nothing is overwritten.
- Target is an existing named pipe (FIFO) or other non-regular file: opened for writing only, no
  fsync, and never deleted, not even on failure. Whoever created the pipe owns it.

The pipe case lets a backup go straight to S3 without the dump ever touching the disk:

```
mkfifo /var/lib/neo4j/backups/neo4j.fifo
aws s3 cp - s3://bucket/neo4j-$(date +%Y%m%d-%H%M%S).dump < /var/lib/neo4j/backups/neo4j.fifo &
cypher-shell -u neo4j "CALL backup.databaseTo('neo4j', 'neo4j.fifo')"
wait; rm /var/lib/neo4j/backups/neo4j.fifo
```

Start the reader first. Opening a pipe for writing blocks until a reader has it open. The
procedure opens the output before the checkpoint and the store-copy lock, so checkpoints never
wait on it, and gives up after 60 s with `no reader opened <path> within 60.0 s`. If the
reader dies mid-stream the write fails with an I/O error (broken pipe) and the procedure throws;
the pipe is left in place.

## Restore

### restore.database: one database, server keeps running

```
cypher-shell -u neo4j -d system "CALL restore.database('app', 'app-20261004-120000.dump')"
```

Replaces one database with a `.dump` from `server.backup.directory` while the server and every other
database keep serving. Only the target database goes offline, for the time it takes to stop, swap
its files and start again. It returns one `ok` row or throws.

The live files are never deleted until the restored database is online:

1. The dump is unpacked into a staging folder (`.hot-restore-<name>-<id>`, next to the databases
   folder and next to the transaction-logs folder) while the database is still serving. A corrupt or
   truncated dump fails here and the database is never stopped.
2. The database is stopped, its folders are renamed into staging and the restored ones renamed into
   place.
3. The database is started; recovery replays the copied transaction log. Once it is online the old
   folders and staging are deleted.
4. If the swap or the start fails, the old folders are moved back and the database is started on
   them again. If even that fails, the error names the folder where the old files were kept.

Rules:

- Call it from `system` (or any database other than the target). It refuses the target itself and
  refuses `system`. Restore `system` with `neo4j-admin`, below.
- `fileName` must be a plain file name inside `server.backup.directory`, as for `backup.databaseTo`.
- It needs free disk space for a second copy of the database while the staging folder exists.
- It uses `STOP DATABASE` / `START DATABASE`, which DozerDB provides. Plain Neo4j Community does not
  support them, so there the restore fails at the stop step, before any live file is touched.
- One restore per database at a time; a second call for the same database waits.

### neo4j-admin database load: offline, or for system

`neo4j-admin database load` looks for `<database>.dump` in `--from-path`, so rename or copy first:

```
cp backups/neo4j-20261004-120000.dump restore-in/neo4j.dump
neo4j-admin database load neo4j --from-path=restore-in --overwrite-destination=true
```

Stop the database (or the server) before loading over it.

Then start Neo4j on the loaded store. Recovery runs on that first start and replays the copied
transaction log. `neo4j-admin database check` works only after that: on a store that has not been
started it refuses with "Active logical log detected". So the order is load, start, stop, check.

## How consistency works

For each database:

1. Resolve the database and fail if it is not started.
2. Take the checkpoint mutex's store-copy lock with a checkpoint as the entry action. Every
   transaction committed so far is now in the store files, and no checkpoint or log pruning can
   run until the lock is released.
3. Archive the store files from the kernel's store-file listing, the same one Neo4j's own store
   copy uses. The listing pins the current Lucene index snapshots, so index files are not deleted
   or changed while they are copied.
4. Only after every store file is written, read the position of the last closed transaction, then
   archive the transaction log files oldest first. The live log is copied only up to that
   position, not to end of file: on Linux the log file is preallocated and its tail is zeros.
5. Release the lock, finish the archive, fsync.

Writes keep committing throughout. When the restored database first starts, recovery replays the
copied log from the checkpoint, which repairs any page that reached disk during the copy.
Transactions closed after the log position was read are not in the backup.

## Build and test

```
./mvnw test                          # Neo4j 5.26.33 (Java 17 bytecode), the default
./mvnw -Pneo4j-2026 test             # Neo4j 2026.10.2 (Java 21)
./mvnw clean package -DskipTests     # target/neo4j-hot-backup-5.26.33.jar
./mvnw -Pneo4j-2026 clean package -DskipTests   # target/neo4j-hot-backup-2026.10.2.jar

bash smoke/smoke-test.sh             # Docker: dozerdb 5.26.33-1.2.1, backup under load, load, start, count, check
IMAGE=graphstack/dozerdb:2026.10.2-1.2.1 PROFILE=neo4j-2026 bash smoke/smoke-test.sh
```

Building needs JDK 21 (it compiles the 5.26 jar for Java 17). Both profiles share `target/`, so run
them one after the other. The smoke test needs Docker and the DozerDB image. It publishes no ports
and removes only the `nhb-*` containers it started.

## Versioning

The jar name carries the Neo4j version it is built against. The plugin uses internal kernel APIs, so
rebuild and rerun the tests for every Neo4j minor version.

Almost all the code is shared (`src/main/java`). The kernel calls that differ between versions
(transaction logs, checkpoints, store file listing) sit in one class, `KernelAccess`, with one copy per
version in `src/neo4j-5.26/` and `src/neo4j-2026/`; the matching test helper is `TestKernel`. A Maven
profile per version picks the folder, the Neo4j version and the Java level. To add a version, add a
profile and a folder with those two classes.

## License

MIT, see [LICENSE](LICENSE). `restore.database` is based on work by [@fabiomarini](https://github.com/fabiomarini).
