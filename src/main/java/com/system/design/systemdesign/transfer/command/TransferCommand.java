package com.system.design.systemdesign.transfer.command;

import java.math.BigDecimal;

/**
 * CQRS COMMAND: Immutable intent to create a transfer.
 * Commands describe WHAT should happen, not how.
 */
public record TransferCommand(String fromAccount, String toAccount, BigDecimal amount) {}
