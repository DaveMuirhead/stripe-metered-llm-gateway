package com.davemuirhead.metered_llm_gateway.completion;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

@Validated
@ConfigurationProperties(prefix = "usage-delivery")
public record UsageDeliveryProperties(
        @DefaultValue("true") boolean enabled,
        @Positive @DefaultValue("50") int batchSize,
        @NotNull @DefaultValue("5m") Duration lease,
        @NotNull @DefaultValue("1m") Duration interval) {
}
