package com.davemuirhead.metered_llm_gateway.completion;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

import com.davemuirhead.metered_llm_gateway.TestcontainersConfiguration;
import com.davemuirhead.metered_llm_gateway.completion.DeliveryResult.Accepted;
import com.davemuirhead.metered_llm_gateway.completion.DeliveryResult.AuthFailure;

/**
 * Runs the worker against the real queue (PostgreSQL) and a scripted sink.
 *
 * <p>The worker bean is switched off in tests (see src/test/resources/config/application.yaml),
 * so each test builds its own worker and calls {@code deliverBatch()} directly. That gives
 * a real database with no background thread and no calls to Stripe.
 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class UsageDeliveryWorkerTests {

    private static final Duration LEASE = Duration.ofMinutes(2);

    @Autowired
    UsageEventQueue queue;

    @Autowired
    UsageLedger ledger;

    @Autowired
    JdbcClient jdbc;

    long tenantId;

    @BeforeEach
    void setUp() {
        // Delete child rows first because of the foreign keys
        jdbc.sql("DELETE FROM usage_events").update();
        jdbc.sql("DELETE FROM requests").update();
        jdbc.sql("DELETE FROM tenants").update();

        tenantId = jdbc.sql("""
                INSERT INTO tenants (name, api_key_hash, stripe_customer_id)
                VALUES ('Test Tenant', 'test-hash', 'cus_test')
                RETURNING id
                """)
                .query(Long.class)
                .single();
    }

    @Test
    void deliversEveryClaimedEvent() {
        completedRequestAt(Instant.now().minusSeconds(60));
        completedRequestAt(Instant.now());
        ScriptedSink sink = new ScriptedSink(Accepted::new, Accepted::new, Accepted::new, Accepted::new);

        workerWith(sink, 10).deliverBatch();

        assertThat(sink.sent).hasSize(4);
        assertThat(sink.sent).allSatisfy(e -> {
            EventRow row = rowOf(e.identifier());
            assertThat(row.state()).isEqualTo("ACCEPTED");
            assertThat(row.claimToken()).isNull();
        });
    }

    @Test
    void sendsOnlyOneBatchPerRunOldestFirst() {
        UUID older = completedRequestAt(Instant.now().minusSeconds(60));
        UUID newer = completedRequestAt(Instant.now());
        ScriptedSink sink = new ScriptedSink(Accepted::new, Accepted::new);

        workerWith(sink, 2).deliverBatch();

        assertThat(sink.sent).extracting(UsageEvent::identifier)
                .containsExactlyInAnyOrder(older + ":input", older + ":output");
        assertThat(rowOf(newer + ":input").state()).isEqualTo("PENDING");
        assertThat(rowOf(newer + ":output").state()).isEqualTo("PENDING");
    }

    /**
     * Accepted, then AuthFailure: the worker must stop sending (the script has no third step,
     * so a third send fails the test) and hand the unsent events back to the queue.
     */
    @Test
    void authFailureStopsTheBatchAndReleasesTheRest() {
        completedRequestAt(Instant.now().minusSeconds(60));
        completedRequestAt(Instant.now());
        ScriptedSink sink = new ScriptedSink(Accepted::new, () -> new AuthFailure("401: Invalid API key"));

        workerWith(sink, 10).deliverBatch();

        assertThat(sink.sent).hasSize(2);
        UsageEvent accepted = sink.sent.get(0);
        UsageEvent failed = sink.sent.get(1);

        assertThat(rowOf(accepted.identifier()).state()).isEqualTo("ACCEPTED");

        // The failed event and the two never sent are all back in the queue, attempts refunded
        List<String> released = allIdentifiers().stream()
                .filter(id -> !id.equals(accepted.identifier()))
                .toList();
        assertThat(released).hasSize(3).contains(failed.identifier());
        assertThat(released).allSatisfy(id -> {
            EventRow row = rowOf(id);
            assertThat(row.state()).isEqualTo("PENDING");
            assertThat(row.attempts()).isZero();
            assertThat(row.claimToken()).isNull();
            assertThat(row.lastError()).isEqualTo("401: Invalid API key");
        });

        // Released means visible at once, not after the lease
        assertThat(queue.claim(10, LEASE)).extracting(UsageEvent::identifier)
                .containsExactlyInAnyOrderElementsOf(released);
    }

    /**
     * An unexpected exception skips the event without recording anything. Its lease is the
     * safety net: it reappears once the lease expires, like an SQS message after a consumer crash.
     */
    @Test
    void unexpectedExceptionLeavesTheEventLeasedAndCarriesOn() {
        completedRequestAt(Instant.now());
        ScriptedSink sink = new ScriptedSink(
                () -> {
                    throw new IllegalStateException("boom");
                },
                Accepted::new);

        workerWith(sink, 10).deliverBatch();

        assertThat(sink.sent).hasSize(2);
        UsageEvent crashed = sink.sent.get(0);
        UsageEvent delivered = sink.sent.get(1);

        assertThat(rowOf(delivered.identifier()).state()).isEqualTo("ACCEPTED");

        EventRow crashedRow = rowOf(crashed.identifier());
        assertThat(crashedRow.state()).isEqualTo("PENDING");
        assertThat(crashedRow.attempts()).isEqualTo(1);
        assertThat(crashedRow.claimToken()).isEqualTo(crashed.claimToken());

        // Hidden until the lease runs out, then claimable again
        assertThat(queue.claim(10, LEASE)).isEmpty();
        expireAllLeases();
        assertThat(queue.claim(10, LEASE)).extracting(UsageEvent::identifier)
                .containsExactly(crashed.identifier());
    }

    @Test
    void emptyQueueSendsNothing() {
        ScriptedSink sink = new ScriptedSink();

        workerWith(sink, 10).deliverBatch();

        assertThat(sink.sent).isEmpty();
    }

    /**
     * A fake {@link UsageSink} that records every event it is sent and answers with the next
     * scripted step. Sending more events than there are steps fails the test with an
     * {@link AssertionError}, which the worker's {@code catch (RuntimeException e)} does not catch.
     */
    static class ScriptedSink implements UsageSink {
        final List<UsageEvent> sent = new ArrayList<>();
        private final Deque<Supplier<DeliveryResult>> steps;

        @SafeVarargs
        ScriptedSink(Supplier<DeliveryResult>... steps) {
            this.steps = new ArrayDeque<>(List.of(steps));
        }
 
        @Override
        public DeliveryResult send(UsageEvent event) {
            sent.add(event);
            if (steps.isEmpty()) {
                throw new AssertionError("unexpected send of " + event.identifier());
            }
            return steps.poll().get();
        }
    }

    private UsageDeliveryWorker workerWith(UsageSink sink, int batchSize) {
        var properties = new UsageDeliveryProperties(true, batchSize, LEASE, Duration.ofMinutes(1));
        return new UsageDeliveryWorker(queue, sink, properties);
    }

    /** Simulates every lease (and backoff) running out. */
    private void expireAllLeases() {
        jdbc.sql("UPDATE usage_events SET next_attempt_at = now() - interval '1 second'").update();
    }

    record EventRow(String state, int attempts, String lastError, OffsetDateTime acceptedAt, UUID claimToken) {
    }

    private EventRow rowOf(String identifier) {
        return jdbc.sql("""
                SELECT state, attempts, last_error, accepted_at, claim_token
                FROM usage_events WHERE identifier = :identifier
                """)
                .param("identifier", identifier)
                .query(EventRow.class)
                .single();
    }

    private List<String> allIdentifiers() {
        return jdbc.sql("SELECT identifier FROM usage_events").query(String.class).list();
    }

    /**
     * Completes a request at the given time, creating its INPUT and OUTPUT events.
     * Returns the request ID.
     */
    private UUID completedRequestAt(Instant occurredAt) {
        UUID requestId = UUID.randomUUID();
        ledger.start(requestId, tenantId, "mock-1");
        ledger.complete(requestId, new TokenUsage(2, 5), occurredAt);
        return requestId;
    }
}
