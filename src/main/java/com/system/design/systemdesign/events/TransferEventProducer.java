package com.system.design.systemdesign.events;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * EVENT-DRIVEN: Publishes domain events to Kafka topics.
 * The producer does not know who will consume these events — loose coupling is the point.
 *
 * Interview talking point: "Publishing to Kafka decouples the transfer write path
 * from fraud checking and notification. Each consumer can scale independently."
 */
@Component
public class TransferEventProducer {

    private static final Logger log = LoggerFactory.getLogger(TransferEventProducer.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public TransferEventProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishTransferInitiated(TransferInitiatedEvent event) {
        log.info("[EVENT-DRIVEN] Publishing to transfer.initiated — transferId: {}", event.transferId());
        kafkaTemplate.send("transfer.initiated", event.transferId().toString(), event);
    }

    public void publishFraudChecked(FraudCheckedEvent event) {
        log.info("[EVENT-DRIVEN] Publishing to transfer.fraud.checked — transferId: {}, result: {}",
                event.transferId(), event.result());
        kafkaTemplate.send("transfer.fraud.checked", event.transferId().toString(), event);
    }
}
