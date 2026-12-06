package com.davemuirhead.metered_llm_gateway.completion;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import com.davemuirhead.metered_llm_gateway.completion.DeliveryResult.AuthFailure;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(prefix = "usage-delivery", name = "enabled", havingValue = "true", matchIfMissing = true)
public class UsageDeliveryWorker {

    private static final Logger log = LoggerFactory.getLogger(UsageDeliveryWorker.class);

    private final UsageEventQueue queue;
    private final UsageSink sink;
    private final UsageDeliveryProperties properties;

    public UsageDeliveryWorker(UsageEventQueue queue, UsageSink sink, UsageDeliveryProperties properties) {
        this.queue = queue;
        this.sink = sink;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${usage-delivery.interval:1m}")
    public void deliverBatch() {
        List<UsageEvent> events = queue.claim(properties.batchSize(), properties.lease());
        for (int i = 0; i < events.size(); i++) {
            UsageEvent event = events.get(i);
            DeliveryResult result = deliverEvent(event);
            if (result instanceof AuthFailure auth) {
                String error = auth.error();
                log.error("Authentication failure delivering usage event {} because {}", event.identifier(), error);
                queue.releaseBatch(events.subList(i + 1, events.size()), error);
                break;
            }
        }
    }

    private DeliveryResult deliverEvent(UsageEvent event) {
        DeliveryResult result = null;
        try {
            result = sink.send(event);
            queue.recordDeliveryResult(event, result);
        } catch (RuntimeException e) {
            log.error("Error delivering usage event {}", event.identifier(), e);
        }
        return result;
    }
}
