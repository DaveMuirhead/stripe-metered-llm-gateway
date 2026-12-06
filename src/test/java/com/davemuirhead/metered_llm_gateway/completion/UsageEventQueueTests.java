package com.davemuirhead.metered_llm_gateway.completion;

import static org.assertj.core.api.Assertions.assertThat;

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
