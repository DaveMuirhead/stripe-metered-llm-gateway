package com.davemuirhead.metered_llm_gateway.completion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

import com.davemuirhead.metered_llm_gateway.TestcontainersConfiguration;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
public class UsageEventQueueTests {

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
    void claimReturnsOldestEventsAndHidesThem() {
        Instant now = Instant.now();
        UUID older = completedRequestAt(now.minusSeconds(60));
        UUID newer = completedRequestAt(now);

        List<UsageEvent> first = queue.claim(2, Duration.ofMinutes(2));

        assertThat(first).extracting(UsageEvent::identifier)
                .containsExactlyInAnyOrder(older + ":input", older + ":output");
        assertThat(first).allSatisfy(e -> {
            assertThat(e.billingCustomerId()).isEqualTo("cus_test");
            assertThat(e.attempts()).isEqualTo(1);
            assertThat(e.claimToken()).isNotNull();
        });

        List<UsageEvent> second = queue.claim(10, Duration.ofMinutes(2));

        assertThat(second).extracting(UsageEvent::identifier)
                .containsExactlyInAnyOrder(newer + ":input", newer + ":output");
    }

    @Test
    void retryHidesEventsUntilBackoffExpires() {
        UUID requestId = completedRequestAt(Instant.now());

        UsageEvent retried = queue.claim(1, Duration.ofMinutes(2)).getFirst();
        String other = retried.identifier().equals(requestId + ":input")
                ? requestId + ":output"
                : requestId + ":input";

        queue.recordDeliveryResult(retried, new DeliveryResult.Retry("503"));

        assertThat(stateOf(retried.identifier())).isEqualTo("RETRY");

        // During the backoff, only the untouched event is claimable
        assertThat(queue.claim(10, Duration.ofMinutes(2)))
                .extracting(UsageEvent::identifier)
                .containsExactly(other);

        // Simulate the backoff expiring
        jdbc.sql("UPDATE usage_events SET next_attempt_at = now() - interval '1 second' WHERE identifier = :identifier")
                .param("identifier", retried.identifier()).update();

        assertThat(queue.claim(10, Duration.ofMinutes(2)))
                .singleElement()
                .satisfies(e -> {
                    assertThat(e.identifier()).isEqualTo(retried.identifier());
                    assertThat(e.attempts()).isEqualTo(2);
                });
    }

    @Test
    void outdatedClaim() {
        UUID requestId = completedRequestAt(Instant.now());

        UsageEvent stale = inputEventFrom(queue.claim(10, Duration.ofMinutes(2)));

        jdbc.sql("UPDATE usage_events SET next_attempt_at = now() - interval '1 second'").update();

        UsageEvent current = inputEventFrom(queue.claim(10, Duration.ofMinutes(2)));

        assertThat(current.claimToken()).isNotEqualTo(stale.claimToken());

        queue.recordDeliveryResult(current, new DeliveryResult.Accepted());
        queue.recordDeliveryResult(stale, new DeliveryResult.Dead("late 404"));

        assertThat(stateOf(requestId + ":input")).isEqualTo("ACCEPTED");
    }

    @Test
    void deadEventKeepsItsErrorAndIsNeverClaimedAgain() {
        UUID requestId = completedRequestAt(Instant.now());
        UsageEvent input = inputEventFrom(queue.claim(10, Duration.ofMinutes(2)));

        queue.recordDeliveryResult(input, new DeliveryResult.Dead("404: No such meter"));

        EventRow row = rowOf(input.identifier());
        assertThat(row.state()).isEqualTo("DEAD");
        assertThat(row.lastError()).isEqualTo("404: No such meter");
        assertThat(row.claimToken()).isNull();

        // Even after every lease expires, only the OUTPUT event comes back
        expireAllLeases();
        assertThat(queue.claim(10, Duration.ofMinutes(2)))
                .extracting(UsageEvent::identifier)
                .containsExactly(requestId + ":output");
    }

    @Test
    void acceptedEventRecordsAcceptedAtAndIsNeverClaimedAgain() {
        UUID requestId = completedRequestAt(Instant.now());
        UsageEvent input = inputEventFrom(queue.claim(10, Duration.ofMinutes(2)));

        queue.recordDeliveryResult(input, new DeliveryResult.Accepted());

        EventRow row = rowOf(input.identifier());
        assertThat(row.state()).isEqualTo("ACCEPTED");
        assertThat(row.acceptedAt()).isNotNull();
        assertThat(row.claimToken()).isNull();

        expireAllLeases();
        assertThat(queue.claim(10, Duration.ofMinutes(2)))
                .extracting(UsageEvent::identifier)
                .containsExactly(requestId + ":output");
    }

    @Test
    void authFailureReleasesEventWithoutChargingAnAttempt() {
        UUID requestId = completedRequestAt(Instant.now());
        UsageEvent input = inputEventFrom(queue.claim(10, Duration.ofMinutes(2)));

        queue.recordDeliveryResult(input, new DeliveryResult.AuthFailure("401: Invalid API key"));

        EventRow row = rowOf(input.identifier());
        assertThat(row.state()).isEqualTo("PENDING");
        assertThat(row.attempts()).isZero();
        assertThat(row.acceptedAt()).isNull();
        assertThat(row.claimToken()).isNull();

        assertThat(queue.claim(10, Duration.ofMinutes(2)))
                .singleElement()
                .satisfies(e -> {
                    assertThat(e.identifier()).isEqualTo(requestId + ":input");
                    assertThat(e.attempts()).isEqualTo(1); // 0 after release, +1 for this claim
                });
    }

    /**
     * The worker's real use: an AuthFailure part-way through a batch releases only
     * the
     * events after it. The events before it must keep their leases.
     */
    @Test
    void releaseBatchReleasesOnlyTheGivenEvents() {
        Instant now = Instant.now();
        completedRequestAt(now.minusSeconds(60));
        completedRequestAt(now);

        List<UsageEvent> batch = queue.claim(10, Duration.ofMinutes(2));
        assertThat(batch).hasSize(4);
        List<UsageEvent> kept = batch.subList(0, 2);
        List<UsageEvent> released = batch.subList(2, 4);

        queue.releaseBatch(released, "401: Invalid API key");

        // Released: back in the queue at once, with the claim's attempt refunded
        assertThat(released).allSatisfy(e -> {
            EventRow row = rowOf(e.identifier());
            assertThat(row.state()).isEqualTo("PENDING");
            assertThat(row.attempts()).isZero();
            assertThat(row.claimToken()).isNull();
            assertThat(row.lastError()).isEqualTo("401: Invalid API key");
        });

        // Not released: still leased under the same token, untouched
        assertThat(kept).allSatisfy(e -> {
            EventRow row = rowOf(e.identifier());
            assertThat(row.attempts()).isEqualTo(1);
            assertThat(row.claimToken()).isEqualTo(e.claimToken());
            assertThat(row.lastError()).isNull();
        });

        // Only the released events can be claimed again
        assertThat(queue.claim(10, Duration.ofMinutes(2)))
                .extracting(UsageEvent::identifier)
                .containsExactlyInAnyOrderElementsOf(released.stream().map(UsageEvent::identifier).toList());
    }

    /**
     * A worker whose lease expired must not release events another worker has since
     * claimed:
     * the old claim tokens no longer match, like an expired SQS receipt handle.
     */
    @Test
    void releaseBatchSkipsEventsReclaimedByAnotherWorker() {
        completedRequestAt(Instant.now());

        List<UsageEvent> stale = queue.claim(10, Duration.ofMinutes(2));
        expireAllLeases();
        List<UsageEvent> current = queue.claim(10, Duration.ofMinutes(2));

        queue.releaseBatch(stale, "late release");

        assertThat(current).allSatisfy(e -> {
            EventRow row = rowOf(e.identifier());
            assertThat(row.attempts()).isEqualTo(2); // not refunded
            assertThat(row.claimToken()).isEqualTo(e.claimToken());
            assertThat(row.lastError()).isNull();
        });
    }

    /** An AuthFailure on the last event of a batch leaves nothing to release. */
    @Test
    void releaseBatchWithNoEventsDoesNothing() {
        completedRequestAt(Instant.now());
        List<UsageEvent> batch = queue.claim(10, Duration.ofMinutes(2));

        assertThatNoException().isThrownBy(() -> queue.releaseBatch(List.of(), "nothing to release"));

        assertThat(batch).allSatisfy(e -> assertThat(rowOf(e.identifier()).claimToken()).isEqualTo(e.claimToken()));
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

    private UsageEvent inputEventFrom(List<UsageEvent> events) {
        return events.stream()
                .filter(e -> e.meter() == Meter.INPUT)
                .findFirst().orElseThrow();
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

    private String stateOf(String identifier) {
        return jdbc.sql("SELECT state FROM usage_events WHERE identifier = :identifier")
                .param("identifier", identifier).query(String.class).single();
    }

}
