package com.phlow.neo4j.backup;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import org.neo4j.dbms.archive.ArchiveInput;
import org.neo4j.wal.checkpoint.CheckPointer;
import org.neo4j.wal.checkpoint.SimpleTriggerInfo;
import org.neo4j.dbms.archive.DumpFormatSelector;
import org.neo4j.kernel.internal.GraphDatabaseAPI;

/** Test-side kernel calls that differ between Neo4j lines. Same API in every src/neo4j-* line. */
final class TestKernel {

    private TestKernel() {}

    static void forceCheckPoint(GraphDatabaseAPI api, String reason) throws IOException {
        api.getDependencyResolver().resolveDependency(CheckPointer.class)
                .forceCheckPoint(new SimpleTriggerInfo(reason));
    }

    /** The decompressed content of a .dump file. */
    static InputStream decompress(Path archive) throws IOException {
        return DumpFormatSelector.decompress(ArchiveInput.StreamInput.of(Files.newInputStream(archive), archive.toString()));
    }
}
