package com.davemuirhead.metered_llm_gateway.completion;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import com.davemuirhead.metered_llm_gateway.completion.DeliveryResult.Accepted;
import com.davemuirhead.metered_llm_gateway.completion.DeliveryResult.AuthFailure;
import com.davemuirhead.metered_llm_gateway.completion.DeliveryResult.Dead;
import com.davemuirhead.metered_llm_gateway.completion.DeliveryResult.Retry;

@Repository
public class UsageEventQueue {

    private static final Duration BACKOFF_BASE = Duration.ofSeconds(5);
    private static final Duration BACKOFF_CAP = Duration.ofHours(1);

    private final JdbcClient jdbc;

    public UsageEventQueue(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public List<UsageEvent> claim(int batchSize, Duration lease) {
        return jdbc.sql("""
                UPDATE usage_events e
                SET attempts = e.attempts + 1,
                    next_attempt_at = now() + make_interval(secs => :leaseSeconds),
                    claim_token = gen_random_uuid()
                FROM tenants t
                WHERE t.id = e.tenant_id
                  AND e.id IN (
                      SELECT id FROM usage_events
                      WHERE state IN ('PENDING', 'RETRY') AND next_attempt_at <= now()
                      ORDER BY occurred_at
                      LIMIT :batchSize
                      FOR UPDATE SKIP LOCKED
                  )
                RETURNING e.identifier, t.stripe_customer_id AS billing_customer_id,
                          e.meter, e.quantity AS value, e.occurred_at, e.attempts, e.claim_token
                                """)
                .param("leaseSeconds", lease.toSeconds())
                .param("batchSize", batchSize)
                .query(UsageEvent.class)
                .list()
                .stream()
                .sorted(Comparator.comparing(UsageEvent::occurredAt)).toList();
    }

    public void recordDeliveryResult(UsageEvent event, DeliveryResult result) {
        switch (result) {
            case Accepted a -> markAccepted(event);
            case Retry r -> markForRetry(event, r.reason(), backoff(event.attempts()));
            case Dead d -> markDead(event, d.error());
            case AuthFailure a -> release(event, a.error());
        }
    }

    private void markAccepted(UsageEvent event) {
        jdbc.sql("""
                UPDATE usage_events
                SET state = 'ACCEPTED', accepted_at = now(), claim_token = NULL
                WHERE identifier = :identifier AND claim_token = :claimToken
                """)
                .param("identifier", event.identifier())
                .param("claimToken", event.claimToken())
                .update();
    }

    private void markForRetry(UsageEvent event, String reason, Duration backoff) {
        jdbc.sql(
                """
                UPDATE usage_events
                SET state = 'RETRY', last_error = :reason, next_attempt_at = now() + make_interval(secs => :backoffSeconds), claim_token = NULL
                WHERE identifier = :identifier AND claim_token = :claimToken
                """)
                .param("identifier", event.identifier())
                .param("claimToken", event.claimToken())
                .param("reason", reason)
                .param("backoffSeconds", backoff.toMillis() / 1000.0)
                .update();
    }

    static Duration backoff(int attempts) {
        long delay = (long) Math.min(BACKOFF_CAP.toMillis(), BACKOFF_BASE.toMillis() * Math.pow(2, attempts - 1));
        long jitter = ThreadLocalRandom.current().nextLong(delay / 2 + 1);
        return Duration.ofMillis(delay / 2 + jitter);
    }

    private void markDead(UsageEvent event, String error) {
        jdbc.sql("""
                UPDATE usage_events
                SET state = 'DEAD', last_error = :error, claim_token = NULL
                WHERE identifier = :identifier AND claim_token = :claimToken
                """)
                .param("identifier", event.identifier())
                .param("claimToken", event.claimToken())
                .param("error", error)
                .update();
    }

    /**
     * Hands a claimed event back to the queue untouched, without charging an attempt,
     * like SQS ChangeMessageVisibility with a timeout of 0.
     */
    public void release(UsageEvent event, String error) {
        jdbc.sql("""
                UPDATE usage_events
                SET last_error = :error, attempts = attempts - 1, next_attempt_at = now(), claim_token = NULL
                WHERE identifier = :identifier AND claim_token = :claimToken
                """)
                .param("identifier", event.identifier())
                .param("claimToken", event.claimToken())
                .param("error", error)
                .update();
    }

    public void releaseBatch(List<UsageEvent> events, String error) {
        if (events.isEmpty())
            return;
        List<UUID> claimTokens = events.stream().map(UsageEvent::claimToken).toList();
        jdbc.sql("""
                UPDATE usage_events
                SET last_error = :error, attempts = attempts - 1, next_attempt_at = now(), claim_token = NULL
                WHERE claim_token IN (:claimTokens)
                """)
                .param("claimTokens", claimTokens)
                .param("error", error)
                .update();
    }
}
