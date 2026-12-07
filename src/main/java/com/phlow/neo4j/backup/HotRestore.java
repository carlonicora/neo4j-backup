package com.phlow.neo4j.backup;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.dbms.archive.IncorrectFormat;
import org.neo4j.dbms.archive.Loader;
import org.neo4j.io.fs.DefaultFileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.logging.InternalLog;

/**
 * Hot restore of one database into a running DBMS from a .dump written by the backup procedures.
 * The server itself never stops; the other databases keep serving. Invoke from a different
 * database than the target, e.g. system.
 *
 * <p>The live files are never deleted before the restored database is confirmed online:
 * <ol>
 *   <li>the dump is loaded into a staging area while the database keeps serving; a bad dump
 *       fails here and the database is never stopped;</li>
 *   <li>the database is stopped, its store and transaction-log directories are renamed aside into
 *       the staging area and the staged ones renamed into place;</li>
 *   <li>the database is started (recovery replays the copied log); once online, the previous
 *       copy and the staging area are deleted;</li>
 *   <li>if the swap or the start fails, the previous directories are renamed back and the
 *       database started on them again.</li>
 * </ol>
 * Staging sits beside the databases root and beside the transaction-logs root (each on its own
 * filesystem, as configured), never inside them, so every swap is a rename.
 */
public final class HotRestore {

    public record Result(String database, Path path, long bytes, long millis) {}

    static final String STAGING_PREFIX = ".hot-restore-";

    /** One restore per database at a time, across all procedure instances. */
    private static final ConcurrentHashMap<String, Object> LOCKS = new ConcurrentHashMap<>();

    private final DatabaseManagementService dbms;
    private final DatabaseControl control;
    private final Config config;
    private final Path backupDirectory;
    private final InternalLog log;

    public HotRestore(DatabaseManagementService dbms, Config config, Path backupDirectory, InternalLog log) {
        this(dbms, new DatabaseControl.SystemDatabase(dbms), config, backupDirectory, log);
    }

    HotRestore(DatabaseManagementService dbms, DatabaseControl control, Config config, Path backupDirectory,
            InternalLog log) {
        this.dbms = dbms;
        this.control = control;
        this.config = config;
        this.backupDirectory = backupDirectory;
        this.log = log;
    }

    public Result run(String name, String fileName, String contextDatabase) throws IOException, IncorrectFormat {
        HotBackup.validateFileName(fileName);
        if (name == null || name.isEmpty()) {
            throw new IllegalArgumentException("name must be a database name");
        }
        if (name.indexOf('`') >= 0) {
            throw new IllegalArgumentException("database name must not contain a backtick: " + name);
        }
        if ("system".equals(name)) {
            throw new IllegalArgumentException("the system database cannot be hot-restored");
        }
        if (name.equals(contextDatabase)) {
            throw new IllegalArgumentException(
                    "restore.database must be invoked from another database than its target, e.g. system");
        }
        if (!dbms.listDatabases().contains(name)) {
            throw new IllegalArgumentException("unknown database: " + name);
        }
        Path archive = backupDirectory.resolve(fileName);
        if (!Files.isRegularFile(archive)) {
            throw new IOException("archive is not a regular file in server.backup.directory: " + archive);
        }
        return restore(name, archive);
    }

    /** The restore itself, after validation; package-private so the swap can be tested without a DBMS. */
    Result restore(String name, Path archive) throws IOException, IncorrectFormat {
        Object lock = LOCKS.computeIfAbsent(name, k -> new Object());
        synchronized (lock) {
            return new Swap(name, archive).run();
        }
    }

    /** One restore attempt: its paths and how far the swap got, so a rollback undoes exactly that. */
    private final class Swap {
        private final String name;
        private final Path archive;
        private final Path liveStore;
        private final Path liveTx;
        private final Path storeStaging;
        private final Path txStaging;
        private final DatabaseLayout staged;
        private final Path previousStore;
        private final Path previousTx;

        private boolean storeAside;
        private boolean txAside;
        private boolean storeInPlace;
        private boolean txInPlace;

        Swap(String name, Path archive) {
            this.name = name;
            this.archive = archive;
            DatabaseLayout live = Neo4jLayout.of(config).databaseLayout(name);
            this.liveStore = live.databaseDirectory();
            this.liveTx = live.getTransactionLogsDirectory();
            // Beside each root (same filesystem as it), never inside it. Both may resolve to one directory.
            String id = STAGING_PREFIX + name + "-" + UUID.randomUUID();
            this.storeStaging = liveStore.getParent().getParent().resolve(id);
            this.txStaging = liveTx.getParent().getParent().resolve(id);
            this.staged = Neo4jLayout.of(Config.newBuilder()
                            .set(GraphDatabaseSettings.neo4j_home, config.get(GraphDatabaseSettings.neo4j_home))
                            .set(GraphDatabaseInternalSettings.databases_root_path, storeStaging.resolve("store"))
                            .set(GraphDatabaseSettings.transaction_logs_root_path, txStaging.resolve("tx"))
                            .build())
                    .databaseLayout(name);
            this.previousStore = storeStaging.resolve("previous-store").resolve(name);
            this.previousTx = txStaging.resolve("previous-tx").resolve(name);
        }

        Result run() throws IOException, IncorrectFormat {
            long started = System.nanoTime();
            long bytes = Files.size(archive);
            log.info("Hot restore of '%s' started from %s", name, archive);

            stage();
            stopTarget();
            try {
                swapIn();
                log.info("Hot restore of '%s': starting on the restored files", name);
                control.start(name);
            } catch (IOException | RuntimeException e) {
                log.error("Hot restore of '" + name + "' failed after stopping; rolling back", e);
                rollback(e);
                throw e;
            }
            log.info("Hot restore of '%s': online, deleting the previous copy", name);
            cleanupAfterSuccess();
            long millis = (System.nanoTime() - started) / 1_000_000;
            log.info("Hot restore of '%s' finished in %d ms", name, millis);
            return new Result(name, archive, bytes, millis);
        }

        /** Loads the dump into staging while the database keeps serving. */
        private void stage() throws IOException, IncorrectFormat {
            try {
                // The Loader requires the parents of both target directories and refuses an existing tx directory.
                Files.createDirectories(staged.databaseDirectory().getParent());
                Files.createDirectories(staged.getTransactionLogsDirectory().getParent());
                log.info("Hot restore of '%s': loading %s into staging %s and %s", name, archive,
                        staged.databaseDirectory(), staged.getTransactionLogsDirectory());
                try (DefaultFileSystemAbstraction fs = new DefaultFileSystemAbstraction()) {
                    new Loader(fs).load(staged, archive);
                }
                log.info("Hot restore of '%s': dump loaded into staging", name);
            } catch (IOException | IncorrectFormat | RuntimeException e) {
                log.error("Hot restore of '" + name + "' failed loading the dump; the database was not stopped", e);
                deleteStaging(e);
                throw e;
            }
        }

        private void stopTarget() throws IOException {
            log.info("Hot restore of '%s': stopping the database", name);
            try {
                control.stop(name);
            } catch (IOException | RuntimeException e) {
                log.error("Hot restore of '" + name + "' failed stopping the database; starting it again", e);
                deleteStaging(e);
                try {
                    control.start(name);
                } catch (IOException | RuntimeException back) {
                    e.addSuppressed(back);
                }
                throw e;
            }
            log.info("Hot restore of '%s': database offline", name);
        }

        private void swapIn() throws IOException {
            Files.createDirectories(previousStore.getParent());
            Files.createDirectories(previousTx.getParent());
            if (Files.exists(liveStore)) {
                move(liveStore, previousStore);
                storeAside = true;
            }
            if (Files.exists(liveTx)) {
                move(liveTx, previousTx);
                txAside = true;
            }
            log.info("Hot restore of '%s': previous files moved aside to %s and %s", name, previousStore, previousTx);
            move(staged.databaseDirectory(), liveStore);
            storeInPlace = true;
            move(staged.getTransactionLogsDirectory(), liveTx);
            txInPlace = true;
            log.info("Hot restore of '%s': restored files moved into %s and %s", name, liveStore, liveTx);
        }

        /** Puts the previous directories back and starts on them; never deletes them unless they are back. */
        private void rollback(Exception cause) {
            try {
                control.stop(name);
            } catch (IOException | RuntimeException e) {
                cause.addSuppressed(e);
                cause.addSuppressed(new IOException("rollback aborted: the database could not be stopped; "
                        + "the previous files are kept at " + previousStore + " and " + previousTx));
                log.error("Hot restore of '%s': rollback aborted, previous files kept at %s and %s",
                        name, previousStore, previousTx);
                return;
            }
            try {
                if (storeInPlace) {
                    move(liveStore, staged.databaseDirectory());
                    storeInPlace = false;
                }
                if (txInPlace) {
                    move(liveTx, staged.getTransactionLogsDirectory());
                    txInPlace = false;
                }
                if (storeAside) {
                    move(previousStore, liveStore);
                    storeAside = false;
                }
                if (txAside) {
                    move(previousTx, liveTx);
                    txAside = false;
                }
            } catch (IOException | RuntimeException e) {
                cause.addSuppressed(e);
                cause.addSuppressed(new IOException("rollback aborted: the previous files could not be moved back; "
                        + "they are kept at " + previousStore + " and " + previousTx));
                log.error("Hot restore of '%s': rollback aborted, previous files kept at %s and %s",
                        name, previousStore, previousTx);
                return;
            }
            log.info("Hot restore of '%s': previous files moved back, starting the database", name);
            deleteStaging(cause);
            try {
                control.start(name);
                log.info("Hot restore of '%s': rolled back, database online on its previous files", name);
            } catch (IOException | RuntimeException e) {
                cause.addSuppressed(e);
                log.error("Hot restore of '" + name + "': rolled back, but the database did not start", e);
            }
        }

        private void cleanupAfterSuccess() {
            try {
                deleteTree(storeStaging);
                deleteTree(txStaging);
            } catch (IOException | RuntimeException e) {
                log.warn("Hot restore of '%s': could not delete staging %s / %s: %s",
                        name, storeStaging, txStaging, e.getMessage());
            }
        }

        private void deleteStaging(Exception cause) {
            try {
                deleteTree(storeStaging);
                deleteTree(txStaging);
            } catch (IOException | RuntimeException e) {
                cause.addSuppressed(e);
            }
        }
    }

    private static void move(Path from, Path to) throws IOException {
        try {
            Files.move(from, to, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(from, to);
        }
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                if (exc != null) {
                    throw exc;
                }
                Files.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
