package com.system.design.systemdesign.events;

import com.system.design.systemdesign.transfer.query.TransferViewRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * CQRS: Updates the read model when a fraud result arrives.
 * This is the only place that writes to read_schema.transfer_views after initial creation.
 * Demonstrates eventual consistency: the read model lags behind the write model
 * until this consumer processes the Kafka event.
 */
@Component
public class ReadModelUpdaterConsumer {

    private static final Logger log = LoggerFactory.getLogger(ReadModelUpdaterConsumer.class);

    private final TransferViewRepository viewRepository;

    public ReadModelUpdaterConsumer(TransferViewRepository viewRepository) {
        this.viewRepository = viewRepository;
    }

    @KafkaListener(topics = "transfer.fraud.checked", groupId = "read-model-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consume(FraudCheckedEvent event) {
        log.info("[CQRS] Updating read model for transfer: {} — fraud result: {}",
                event.transferId(), event.result());
        viewRepository.findById(event.transferId()).ifPresent(view -> {
            view.setStatus(event.result());
            view.setFraudResult(event.result());
            view.setUpdatedAt(LocalDateTime.now());
            viewRepository.save(view);
            log.info("[CQRS] Read model updated. TransferId: {}, status: {}", event.transferId(), event.result());
        });
    }
}
