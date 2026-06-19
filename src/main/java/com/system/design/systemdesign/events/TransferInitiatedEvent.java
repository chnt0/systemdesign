package com.system.design.systemdesign.events;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * EVENT-DRIVEN: Published to Kafka topic "transfer.initiated" after a transfer is persisted.
 * Consumed by FraudCheckConsumer. Decouples the write side from fraud checking.
 */
public record TransferInitiatedEvent(
        UUID transferId,
        String fromAccount,
        String toAccount,
        BigDecimal amount
) {}
