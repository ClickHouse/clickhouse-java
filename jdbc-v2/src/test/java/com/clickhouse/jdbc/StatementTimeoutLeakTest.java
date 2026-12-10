package com.clickhouse.jdbc;

import com.clickhouse.client.api.ClientConfigProperties;
import com.clickhouse.client.api.ServerException;
import com.clickhouse.client.api.query.QuerySettings;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.common.ConsoleNotifier;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.http.Fault;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

/**
 * #3540: with {@code async=true} and {@code setQueryTimeout(...)}, a timed-out
 * {@code future.get(queryTimeout, ...)} drops the future. When it completes later in the
 * background its response must be closed, otherwise the pooled HTTP connection leaks.
 *
 * <p>The unit tests exercise the helper with a fake future (no server, no mock framework on
 * the classpath) and run in the surefire phase. The integration tests need a live server
 * (the testcontainers harness from {@link JdbcIntegrationTest}) and run only under the
 * {@code integration} group (failsafe).
 */
public class StatementTimeoutLeakTest extends JdbcIntegrationTest {

    private static final class FakeCloseable implements AutoCloseable {
        private final CountDownLatch closedLatch = new CountDownLatch(1);
        private final boolean failOnClose;
        private volatile int closeCount;

        FakeCloseable(boolean failOnClose) {
            this.failOnClose = failOnClose;
        }

        @Override
        public void close() throws Exception {
            closeCount++;
            closedLatch.countDown();
            if (failOnClose) {
                throw new Exception("close failed");
            }
        }

        boolean awaitClosed(long timeout, TimeUnit unit) throws InterruptedException {
            return closedLatch.await(timeout, unit);
        }

        int closeCount() {
            return closeCount;
        }
    }

    @Test(groups = {"unit"})
    public void testCloseResponseOnTimeoutClosesLateResponse() throws Exception {
        CompletableFuture<FakeCloseable> future = new CompletableFuture<>();
        StatementImpl.closeResponseOnTimeout(future);
        FakeCloseable response = new FakeCloseable(false);
        future.complete(response);
        assertTrue(response.awaitClosed(5, TimeUnit.SECONDS),
                "response completing after the timeout must be closed");
        assertEquals(response.closeCount(), 1);
    }

    @Test(groups = {"unit"})
    public void testCloseResponseOnTimeoutIgnoresFailureAndNullFuture() throws Exception {
        StatementImpl.closeResponseOnTimeout(null);

        CompletableFuture<FakeCloseable> failed = new CompletableFuture<>();
        StatementImpl.closeResponseOnTimeout(failed);
        failed.completeExceptionally(new RuntimeException("boom"));
        // nothing to close; completing exceptionally must not throw here

        CompletableFuture<FakeCloseable> closeThrows = new CompletableFuture<>();
        StatementImpl.closeResponseOnTimeout(closeThrows);
        FakeCloseable response = new FakeCloseable(true);
        closeThrows.complete(response); // must not throw despite close() failing
        assertTrue(response.awaitClosed(5, TimeUnit.SECONDS));
        assertEquals(response.closeCount(), 1);
    }

    @Test(groups = {"unit"})
    public void testCloseResponseOnTimeoutAlreadyCompleted() throws Exception {
        FakeCloseable response = new FakeCloseable(false);
        CompletableFuture<FakeCloseable> future = CompletableFuture.completedFuture(response);
        StatementImpl.closeResponseOnTimeout(future);
        assertEquals(response.closeCount(), 1,
                "whenComplete on an already-completed future runs immediately");
    }

    @Test(groups = {"unit"})
    public void testIsTimeoutOrInterrupted() {
        assertTrue(StatementImpl.isTimeoutOrInterrupted(new TimeoutException()));
        assertTrue(StatementImpl.isTimeoutOrInterrupted(new InterruptedException()));
        assertTrue(StatementImpl.isTimeoutOrInterrupted(
                new ExecutionException(new TimeoutException())));
        assertTrue(StatementImpl.isTimeoutOrInterrupted(
                new RuntimeException(new InterruptedException())));
        assertFalse(StatementImpl.isTimeoutOrInterrupted(new RuntimeException("x")));
        assertFalse(StatementImpl.isTimeoutOrInterrupted(
                new ServerException(159, "TIMEOUT_EXCEEDED", 0, null)));
        assertFalse(StatementImpl.isTimeoutOrInterrupted(null));
    }

    @Test(groups = {"unit"})
    public void testRestoreInterruptFlagOnlyForInterrupted() {
        try {
            assertFalse(Thread.currentThread().isInterrupted());
            StatementImpl.restoreInterruptFlag(new TimeoutException());
            assertFalse(Thread.currentThread().isInterrupted());
            StatementImpl.restoreInterruptFlag(new InterruptedException());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted(); // clear flag for other tests
        }
    }

    @Test(groups = {"unit"})
    public void testTimedGetTimeoutThenLateCompletionClosesResponse() throws Exception {
        // Simulates the production pattern: get(timeout) times out, helper attaches
        // whenComplete, background request later completes with a response.
        CompletableFuture<FakeCloseable> future = new CompletableFuture<>();
        AtomicReference<Throwable> timedOut = new AtomicReference<>();
        Thread waiter = new Thread(() -> {
            try {
                future.get(200, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                timedOut.set(e);
                if (StatementImpl.isTimeoutOrInterrupted(e)) {
                    StatementImpl.closeResponseOnTimeout(future);
                }
            }
        });
        waiter.start();
        waiter.join(5000);
        assertTrue(timedOut.get() instanceof TimeoutException,
                "expected TimeoutException, got " + timedOut.get());

        FakeCloseable response = new FakeCloseable(false);
        future.complete(response);
        assertTrue(response.awaitClosed(5, TimeUnit.SECONDS),
                "late response after timeout must be closed (pool leak fix)");
    }

    // ---- update paths: a close failure on a never-read body must not be swallowed ----
    // executeUpdate/executeUpdateStreamImpl never call getInputStream(), so when the
    // response body ends early (server-side failure after the response started) the
    // transport close is the only failure signal. It must surface as an SQLException,
    // as it did under the original try-with-resources, not be logged away by a quiet
    // close while the update count is returned as success (PR #3633 review finding).

    @Test(groups = {"unit"})
    public void testExecuteUpdatePropagatesCloseFailure() throws Exception {
        SQLException thrown = expectThrows(SQLException.class,
                () -> executeUpdateAgainstTruncatedBody(false));
        assertTrue(hasCauseWithMessage(thrown, "Failed to close response"),
                "close failure must reach the caller, got: " + thrown);
    }

    @Test(groups = {"unit"})
    public void testExecuteUpdateStreamPropagatesCloseFailure() throws Exception {
        SQLException thrown = expectThrows(SQLException.class,
                () -> executeUpdateAgainstTruncatedBody(true));
        assertTrue(hasCauseWithMessage(thrown, "Failed to close response"),
                "close failure must reach the caller, got: " + thrown);
    }

    private static void executeUpdateAgainstTruncatedBody(boolean stream) throws Exception {
        // 200 + summary header, then a malformed chunk: headers complete (so the client
        // returns a response) but closing the unread body fails in the transport.
        WireMockServer server = new WireMockServer(WireMockConfiguration.options()
                .dynamicPort().notifier(new ConsoleNotifier(false)));
        server.start();
        try {
            server.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse().withStatus(HttpStatus.SC_OK)
                            .withHeader(HttpHeaders.TRANSFER_ENCODING, "chunked")
                            .withHeader("X-ClickHouse-Summary", "{\"written_rows\":\"3\"}")
                            .withFault(Fault.MALFORMED_RESPONSE_CHUNK))
                    .build());
            Properties p = new Properties();
            p.setProperty(ClientConfigProperties.COMPRESS_SERVER_RESPONSE.getKey(), "false");
            p.setProperty(ClientConfigProperties.SERVER_TIMEZONE.getKey(), "UTC"); // no server-info query
            p.setProperty("retry", "0");
            try (Connection conn = new ConnectionImpl("jdbc:clickhouse://localhost:" + server.port() + "/default", p)) {
                if (stream) {
                    new StatementImpl((ConnectionImpl) conn)
                            .executeUpdateStreamImpl("INSERT INTO t VALUES (1)", out -> out.write(1), new QuerySettings());
                } else {
                    conn.createStatement().executeUpdate("INSERT INTO t VALUES (1)");
                }
            }
        } finally {
            server.stop();
        }
    }

    private static boolean hasCauseWithMessage(Throwable throwable, String message) {
        for (Throwable t = throwable; t != null; t = t.getCause()) {
            if (message.equals(t.getMessage())) {
                return true;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return false;
    }

    // ---- integration: needs a live ClickHouse server (failsafe / testcontainers) ----

    @Test(groups = {"integration"})
    public void testAsyncTimeoutDoesNotExhaustPoolExecuteQuery() throws Exception {
        Properties props = asyncSmallPool();
        String slow = "SELECT count() FROM numbers(100) WHERE sleepEachRow(0.1) = 0"
                + " SETTINGS max_block_size = 1";
        try (Connection conn = getJdbcConnection(props)) {
            for (int i = 0; i < 3; i++) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.setQueryTimeout(1);
                    expectThrows(SQLTimeoutException.class, () -> stmt.executeQuery(slow));
                }
            }
            // Timed-out queries keep running server-side (out of scope, #3540); wait for
            // them to finish so the whenComplete callbacks can return the connections.
            Thread.sleep(12_000);
            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 1);
            }
        }
    }

    @Test(groups = {"integration"})
    public void testAsyncTimeoutDoesNotExhaustPoolExecuteUpdate() throws Exception {
        Properties props = asyncSmallPool();
        String slowInsert = "INSERT INTO system.null SELECT number FROM numbers(100) "
                + "WHERE sleepEachRow(0.1) = 0 SETTINGS max_block_size = 1";
        try (Connection conn = getJdbcConnection(props)) {
            for (int i = 0; i < 3; i++) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.setQueryTimeout(1);
                    expectThrows(SQLTimeoutException.class, () -> stmt.executeUpdate(slowInsert));
                }
            }
            Thread.sleep(12_000);
            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT 1")) {
                assertTrue(rs.next());
                assertEquals(rs.getInt(1), 1);
            }
        }
    }

    private static Properties asyncSmallPool() {
        Properties props = new Properties();
        props.setProperty(ClientConfigProperties.ASYNC_OPERATIONS.getKey(), "true");
        props.setProperty(ClientConfigProperties.HTTP_MAX_OPEN_CONNECTIONS.getKey(), "2");
        return props;
    }
}
