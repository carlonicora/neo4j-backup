package com.phlow.neo4j.backup;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.neo4j.dbms.api.DatabaseManagementService;

/** Stops and starts one database and waits for it; behind an interface so the restore swap can be tested. */
interface DatabaseControl {

    /** Stops the database and returns once it is offline; an already offline database is fine. */
    void stop(String name) throws IOException;

    /** Starts the database and returns once it is online. */
    void start(String name) throws IOException;

    /** STOP DATABASE / START DATABASE through the system database, polling SHOW DATABASES. */
    final class SystemDatabase implements DatabaseControl {
        private static final long STOP_WAIT_MILLIS = 120_000;
        private static final long START_WAIT_MILLIS = 600_000;
        private static final long POLL_MILLIS = 200;

        private final DatabaseManagementService dbms;

        SystemDatabase(DatabaseManagementService dbms) {
            this.dbms = dbms;
        }

        @Override
        public void stop(String name) throws IOException {
            try {
                dbms.database("system").executeTransactionally("STOP DATABASE `" + name + "`");
            } catch (RuntimeException e) {
                if (!"offline".equals(status(name))) {
                    throw e;
                }
            }
            awaitStatus(name, "offline", STOP_WAIT_MILLIS, "stop");
        }

        @Override
        public void start(String name) throws IOException {
            dbms.database("system").executeTransactionally("START DATABASE `" + name + "`");
            awaitStatus(name, "online", START_WAIT_MILLIS, "start");
        }

        private String status(String name) {
            return dbms.database("system").executeTransactionally(
                    "SHOW DATABASES YIELD name, currentStatus WHERE name = $name RETURN currentStatus",
                    Map.of("name", name),
                    r -> r.hasNext() ? (String) r.next().get("currentStatus") : null);
        }

        private void awaitStatus(String name, String want, long timeoutMillis, String phase) throws IOException {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            String status = null;
            while (System.nanoTime() < deadline) {
                status = status(name);
                if (want.equals(status)) {
                    return;
                }
                try {
                    Thread.sleep(POLL_MILLIS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting to " + phase + " database " + name, e);
                }
            }
            throw new IOException("Database " + name + " did not become " + want + " within "
                    + timeoutMillis / 1000 + " s during " + phase + "; last status: " + status);
        }
    }
}
