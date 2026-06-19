package com.system.design.systemdesign.transfer.command;

import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

/**
 * CQRS WRITE MODEL: The authoritative record of a transfer.
 * Persisted to write_schema.transfers. Never read by query endpoints.
 */
@Entity
@Table(name = "transfers", schema = "write_schema")
public class Transfer {

    @Id
    private UUID id;
    private String fromAccount;
    private String toAccount;
    private BigDecimal amount;
    private String status;
    private LocalDateTime createdAt;

    protected Transfer() {}

    public Transfer(UUID id, String fromAccount, String toAccount,
                    BigDecimal amount, String status, LocalDateTime createdAt) {
        this.id = id;
        this.fromAccount = fromAccount;
        this.toAccount = toAccount;
        this.amount = amount;
        this.status = status;
        this.createdAt = createdAt;
    }

    public UUID getId() { return id; }
    public String getFromAccount() { return fromAccount; }
    public String getToAccount() { return toAccount; }
    public BigDecimal getAmount() { return amount; }
    public String getStatus() { return status; }
    public LocalDateTime getCreatedAt() { return createdAt; }
}
