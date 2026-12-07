package com.phlow.neo4j.backup;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.function.LongConsumer;
import org.neo4j.common.DependencyResolver;
import org.neo4j.graphdb.Resource;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.kernel.database.Database;
import org.neo4j.kernel.impl.transaction.log.LogPosition;
import org.neo4j.kernel.impl.transaction.log.checkpoint.CheckPointer;
import org.neo4j.kernel.impl.transaction.log.checkpoint.SimpleTriggerInfo;
import org.neo4j.kernel.impl.transaction.log.checkpoint.StoreCopyCheckPointMutex;
import org.neo4j.kernel.impl.transaction.log.files.LogFile;
import org.neo4j.kernel.impl.transaction.log.files.LogFiles;
import org.neo4j.kernel.impl.transaction.log.files.checkpoint.CheckpointFile;
import org.neo4j.storageengine.api.StoreFileMetadata;
import org.neo4j.storageengine.api.ClosedTransactionMetadata;
import org.neo4j.storageengine.api.TransactionIdStore;

/** The kernel calls HotBackup needs, for Neo4j 5.26. Same API in every src/neo4j-* line. */
final class KernelAccess {

    private final Database database;
    private final CheckPointer checkPointer;
    private final TransactionIdStore txIdStore;
    private final LogFiles logs;

    private KernelAccess(Database database, CheckPointer checkPointer, TransactionIdStore txIdStore, LogFiles logs) {
        this.database = database;
        this.checkPointer = checkPointer;
        this.txIdStore = txIdStore;
        this.logs = logs;
    }

    static KernelAccess resolve(DependencyResolver deps) {
        return new KernelAccess(
                deps.resolveDependency(Database.class),
                deps.resolveDependency(CheckPointer.class),
                deps.resolveDependency(TransactionIdStore.class),
                deps.resolveDependency(LogFiles.class));
    }

    /** Takes the store-copy lock, checkpointing first; checkpoints stay blocked until the lock is closed. */
    Resource checkpointUnderStoreCopyLock(String reason, LongConsumer appendIndex) throws IOException {
        StoreCopyCheckPointMutex mutex = database.getStoreCopyCheckPointMutex();
        return mutex.storeCopy(() -> appendIndex.accept(checkPointer.tryCheckPoint(new SimpleTriggerInfo(reason))));
    }

    /** The kernel's store file listing without log files; closing it releases the pinned Lucene snapshots. */
    ResourceIterator<Path> storeFiles() throws IOException {
        ResourceIterator<StoreFileMetadata> listing = database.getStoreFileListing().builder().excludeLogFiles().build();
        return listing.map(StoreFileMetadata::path);
    }

    long lastCommittedTransactionId() {
        return txIdStore.getLastCommittedTransactionId();
    }

    long lastClosedTransactionId() {
        return txIdStore.getLastClosedTransactionId();
    }

    LogBound lastClosedTransaction() {
        ClosedTransactionMetadata closed = txIdStore.getLastClosedTransaction();
        LogPosition position = closed.logPosition();
        return new LogBound(position.getLogVersion(), position.getByteOffset(), closed.transactionId().id());
    }

    /** Checkpoint files, oldest first. */
    List<Path> checkpointFiles() throws IOException {
        CheckpointFile checkpointFile = logs.getCheckpointFile();
        return Arrays.stream(checkpointFile.getDetachedCheckpointFiles())
                .sorted(Comparator.comparingLong(checkpointFile::getDetachedCheckpointLogFileVersion))
                .toList();
    }

    /** Transaction log files, oldest first. */
    List<Path> transactionLogFiles() throws IOException {
        LogFile logFile = logs.getLogFile();
        return Arrays.stream(logFile.getMatchedFiles())
                .sorted(Comparator.comparingLong(logFile::getLogVersion))
                .toList();
    }

    long transactionLogVersion(Path transactionLogFile) {
        return logs.getLogFile().getLogVersion(transactionLogFile);
    }
}
