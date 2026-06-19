package com.system.design.systemdesign.transfer.command;

import com.system.design.systemdesign.events.TransferEventProducer;
import com.system.design.systemdesign.events.TransferInitiatedEvent;
import com.system.design.systemdesign.hashing.IdempotencyService;
import com.system.design.systemdesign.transfer.query.TransferView;
import com.system.design.systemdesign.transfer.query.TransferViewRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

/**
 * CQRS COMMAND HANDLER: Handles the TransferCommand.
 *
 * Write flow:
 *  1. Idempotency check (Hashing pattern)
 *  2. Persist to write_schema.transfers
 *  3. Create initial read_schema.transfer_views entry (pragmatic: avoids extra Kafka consumer)
 *  4. Store idempotency key in Redis
 *  5. Publish TransferInitiatedEvent to Kafka (Event-Driven pattern)
 *
 * Note: In strict CQRS, step 3 would be handled by a Kafka consumer — the read model
 * would only update via events (eventual consistency). This is a pragmatic simplification
 * for demo clarity; the read model update via FraudCheckedEvent still demonstrates CQRS.
 */
@Service
public class TransferCommandHandler {

    private static final Logger log = LoggerFactory.getLogger(TransferCommandHandler.class);

    private final TransferRepository transferRepository;
    private final TransferViewRepository viewRepository;
    private final TransferEventProducer eventProducer;
    private final IdempotencyService idempotencyService;

    public TransferCommandHandler(TransferRepository transferRepository,
                                   TransferViewRepository viewRepository,
                                   TransferEventProducer eventProducer,
                                   IdempotencyService idempotencyService) {
        this.transferRepository = transferRepository;
        this.viewRepository = viewRepository;
        this.eventProducer = eventProducer;
        this.idempotencyService = idempotencyService;
    }

    @Transactional
    public TransferResult handle(TransferCommand command) {
        // HASHING: Check for duplicate transfer
        Optional<String> existing = idempotencyService.findExisting(
                command.fromAccount(), command.toAccount(), command.amount());
        if (existing.isPresent()) {
            log.info("[CQRS] Duplicate transfer rejected. TransferId: {}", existing.get());
            return new TransferResult(UUID.fromString(existing.get()), "DUPLICATE");
        }

        UUID id = UUID.randomUUID();

        // CQRS WRITE SIDE: Persist to write DB (authoritative source of truth)
        Transfer transfer = new Transfer(id, command.fromAccount(), command.toAccount(),
                command.amount(), "INITIATED", LocalDateTime.now());
        transferRepository.save(transfer);
        log.info("[CQRS] Transfer saved to write DB. Id: {}", id);

        // CQRS READ SIDE: Initialize read model (status will be updated via Kafka event)
        TransferView view = new TransferView(id, command.fromAccount(), command.toAccount(),
                command.amount(), "INITIATED", null, LocalDateTime.now());
        viewRepository.save(view);
        log.info("[CQRS] Transfer view initialized in read DB. Id: {}", id);

        // HASHING: Store idempotency key
        idempotencyService.store(command.fromAccount(), command.toAccount(), command.amount(), id.toString());

        // EVENT-DRIVEN: Publish event — fraud check and notification happen asynchronously
        eventProducer.publishTransferInitiated(
                new TransferInitiatedEvent(id, command.fromAccount(), command.toAccount(), command.amount()));

        return new TransferResult(id, "INITIATED");
    }

    public record TransferResult(UUID transferId, String status) {}
}
