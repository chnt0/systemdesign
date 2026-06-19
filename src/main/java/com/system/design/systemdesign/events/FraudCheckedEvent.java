package com.system.design.systemdesign.events;

import java.util.UUID;

/**
 * EVENT-DRIVEN: Published to Kafka topic "transfer.fraud.checked" after fraud check completes.
 * Consumed by ReadModelUpdaterConsumer and NotificationConsumer independently.
 * result values: "APPROVED", "REJECTED", "PENDING_MANUAL_REVIEW"
 */
public record FraudCheckedEvent(
        UUID transferId,
        String result
) {}
