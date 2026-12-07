package com.phlow.neo4j.backup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.dbms.api.DatabaseManagementServiceBuilder;
import org.neo4j.dbms.archive.IncorrectFormat;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.kernel.api.procedure.GlobalProcedures;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.logging.NullLog;

class HotRestoreTest {
    @TempDir Path home;
    @TempDir Path backups;
    @TempDir Path targetHome;

    DatabaseManagementService dbms;
    GraphDatabaseAPI api;

    @BeforeEach
    void start() throws Exception {
        dbms = new DatabaseManagementServiceBuilder(home)
                .setConfig(BackupSettings.backup_directory, backups)
                .build();
        api = (GraphDatabaseAPI) dbms.database("neo4j");
        api.getDependencyResolver().resolveDependency(GlobalProcedures.class).registerProcedure(BackupProcedures.class);
    }

    @AfterEach
    void stop() {
        if (dbms != null) {
            dbms.shutdown();
        }
    }

    // --- validation through the real procedure (ported from the fork) ---

    @Test
    void procedureRestoreRejectsSystemDatabase() {
        assertThatThrownBy(() -> api.executeTransactionally(
                        "CALL restore.database('system', 'x.dump')", Map.of(), r -> r.stream().toList()))
                .hasMessageContaining("system database cannot be hot-restored");
    }

    @Test
    void procedureRestoreRejectsItsOwnDatabase() {
        assertThatThrownBy(() -> api.executeTransactionally(
                        "CALL restore.database('neo4j', 'x.dump')", Map.of(), r -> r.stream().toList()))
                .hasMessageContaining("another database");
    }

    @Test
    void procedureRestoreRejectsUnknownDatabase() {
        assertThatThrownBy(() -> api.executeTransactionally(
                        "CALL restore.database('nope', 'x.dump')", Map.of(), r -> r.stream().toList()))
                .hasMessageContaining("unknown database: nope");
    }

    @Test
    void procedureRestoreRejectsNonPlainFileNameBeforeNameChecks() {
        assertThatThrownBy(() -> api.executeTransactionally(
                        "CALL restore.database('nope', '../x.dump')", Map.of(), r -> r.stream().toList()))
                .hasMessageContaining("fileName must be a plain file name");
    }

    // --- the swap, with a fake stop/start on a separate (shut down) DBMS home ---

    @Test
    void restoreSwapsRestoredFilesInAndDropsThePreviousCopy() throws Exception {
        Path dump = backupWith100Nodes();
        Config target = prepareTarget();
        Map<String, String> before = snapshot(target);
        FakeControl control = new FakeControl(0);

        HotRestore.Result r = hotRestore(control, target).restore("neo4j", dump);

        assertThat(r.database()).isEqualTo("neo4j");
        assertThat(r.bytes()).isEqualTo(Files.size(dump));
        assertThat(control.calls).containsExactly("stop neo4j", "start neo4j");
        assertThat(snapshot(target)).isNotEqualTo(before);
        assertNoStaging();
        assertThat(countNodes("T")).isEqualTo(100);
        assertThat(countNodes("Old")).isEqualTo(0);
    }

    @Test
    void truncatedDumpLeavesLiveFilesUntouchedAndNeverStops() throws Exception {
        Path dump = backupWith100Nodes();
        byte[] all = Files.readAllBytes(dump);
        Path truncated = Files.write(backups.resolve("truncated.dump"), java.util.Arrays.copyOf(all, all.length / 2));
        assertBadDumpIsHarmless(truncated);
    }

    @Test
    void garbageDumpLeavesLiveFilesUntouchedAndNeverStops() throws Exception {
        Path garbage = Files.writeString(backups.resolve("garbage.dump"), "this is not a neo4j dump");
        assertBadDumpIsHarmless(garbage);
    }

    @Test
    void failedStartPutsThePreviousFilesBack() throws Exception {
        Path dump = backupWith100Nodes();
        Config target = prepareTarget();
        Map<String, String> before = snapshot(target);
        FakeControl control = new FakeControl(1);

        assertThatThrownBy(() -> hotRestore(control, target).restore("neo4j", dump))
                .isSameAs(control.startFailure);

        assertThat(control.calls).containsExactly("stop neo4j", "start neo4j", "stop neo4j", "start neo4j");
        assertThat(snapshot(target)).isEqualTo(before);
        assertNoStaging();
        assertThat(countNodes("Old")).isEqualTo(5);
        assertThat(countNodes("T")).isEqualTo(0);
    }

    private void assertBadDumpIsHarmless(Path dump) throws Exception {
        Config target = prepareTarget();
        Map<String, String> before = snapshot(target);
        FakeControl control = new FakeControl(0);

        assertThatThrownBy(() -> hotRestore(control, target).restore("neo4j", dump))
                .isInstanceOfAny(IOException.class, IncorrectFormat.class);

        assertThat(control.calls).isEmpty();
        assertThat(snapshot(target)).isEqualTo(before);
        assertNoStaging();
    }

    private HotRestore hotRestore(DatabaseControl control, Config target) {
        return new HotRestore(null, control, target, backups, NullLog.getInstance());
    }

    private Path backupWith100Nodes() throws IOException {
        api.executeTransactionally("UNWIND range(1, 100) AS i CREATE (:T {i: i})");
        return new HotBackup(backups, Clock.systemUTC(), NullLog.getInstance()).run(api).path();
    }

    /** A shut-down DBMS home whose neo4j database holds 5 :Old nodes; returns its config. */
    private Config prepareTarget() {
        DatabaseManagementService t = new DatabaseManagementServiceBuilder(targetHome).build();
        try {
            t.database("neo4j").executeTransactionally("UNWIND range(1, 5) AS i CREATE (:Old {i: i})");
        } finally {
            t.shutdown();
        }
        return Config.newBuilder().set(GraphDatabaseSettings.neo4j_home, targetHome.toAbsolutePath()).build();
    }

    private long countNodes(String label) {
        DatabaseManagementService t = new DatabaseManagementServiceBuilder(targetHome).build();
        try {
            return t.database("neo4j").executeTransactionally(
                    "MATCH (n:" + label + ") RETURN count(n) AS c", Map.of(), res -> (Long) res.next().get("c"));
        } finally {
            t.shutdown();
        }
    }

    private void assertNoStaging() throws IOException {
        Path data = targetHome.resolve("data");
        try (Stream<Path> s = Files.walk(data)) {
            assertThat(s.map(p -> p.getFileName().toString())
                            .filter(n -> n.startsWith(HotRestore.STAGING_PREFIX)))
                    .isEmpty();
        }
    }

    /** Relative path -> SHA-256 of every file in the live store and transaction-log directories. */
    private static Map<String, String> snapshot(Config config) throws IOException {
        DatabaseLayout live = Neo4jLayout.of(config).databaseLayout("neo4j");
        Map<String, String> out = new TreeMap<>();
        for (Path root : List.of(live.databaseDirectory(), live.getTransactionLogsDirectory())) {
            assertThat(root).isDirectory();
            try (Stream<Path> s = Files.walk(root)) {
                s.filter(Files::isRegularFile).forEach(p -> out.put(
                        root.getFileName() + "@" + root.getParent().getFileName() + "/" + root.relativize(p),
                        sha256(p)));
            }
        }
        assertThat(out).isNotEmpty();
        return out;
    }

    private static String sha256(Path p) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(p)));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Records stop/start; the first {@code failingStarts} starts throw {@link #startFailure}. */
    private static final class FakeControl implements DatabaseControl {
        final List<String> calls = new ArrayList<>();
        final IOException startFailure = new IOException("start failed (test)");
        private int failingStarts;

        FakeControl(int failingStarts) {
            this.failingStarts = failingStarts;
        }

        @Override
        public void stop(String name) {
            calls.add("stop " + name);
        }

        @Override
        public void start(String name) throws IOException {
            calls.add("start " + name);
            if (failingStarts > 0) {
                failingStarts--;
                throw startFailure;
            }
        }
    }
}
