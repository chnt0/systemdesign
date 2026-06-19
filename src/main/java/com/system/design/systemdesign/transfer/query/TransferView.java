package com.system.design.systemdesign.transfer.query;

import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

/**
 * CQRS READ MODEL: A denormalized view of a transfer, optimized for display.
 * Updated exclusively via Kafka events — never written directly by command handlers
 * (except for initial creation, as a pragmatic simplification).
 * Lives in read_schema.transfer_views.
 */
@Entity
@Table(name = "transfer_views", schema = "read_schema")
public class TransferView {

    @Id
    private UUID id;
    private String fromAccount;
    private String toAccount;
    private BigDecimal amount;
    private String status;
    private String fraudResult;
    private LocalDateTime updatedAt;

    protected TransferView() {}

    public TransferView(UUID id, String fromAccount, String toAccount, BigDecimal amount,
                        String status, String fraudResult, LocalDateTime updatedAt) {
        this.id = id;
        this.fromAccount = fromAccount;
        this.toAccount = toAccount;
        this.amount = amount;
        this.status = status;
        this.fraudResult = fraudResult;
        this.updatedAt = updatedAt;
    }

    public UUID getId() { return id; }
    public String getFromAccount() { return fromAccount; }
    public String getToAccount() { return toAccount; }
    public BigDecimal getAmount() { return amount; }
    public String getStatus() { return status; }
    public String getFraudResult() { return fraudResult; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }

    public void setStatus(String status) { this.status = status; }
    public void setFraudResult(String fraudResult) { this.fraudResult = fraudResult; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
