package com.system.design.systemdesign.events;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * EVENT-DRIVEN: Listens to "transfer.initiated" topic.
 * Delegates fraud check to FraudCallWrapper (which applies Circuit Breaker + Retry).
 * Publishes FraudCheckedEvent after the check completes (or fallback fires).
 */
@Component
public class FraudCheckConsumer {

    private static final Logger log = LoggerFactory.getLogger(FraudCheckConsumer.class);

    private final FraudCallWrapper fraudCallWrapper;
    private final TransferEventProducer eventProducer;

    public FraudCheckConsumer(FraudCallWrapper fraudCallWrapper, TransferEventProducer eventProducer) {
        this.fraudCallWrapper = fraudCallWrapper;
        this.eventProducer = eventProducer;
    }

    @KafkaListener(topics = "transfer.initiated", groupId = "fraud-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consume(TransferInitiatedEvent event) {
        log.info("[EVENT-DRIVEN] Received TransferInitiatedEvent for: {}", event.transferId());
        String result = fraudCallWrapper.callWithResilience(event);
        eventProducer.publishFraudChecked(new FraudCheckedEvent(event.transferId(), result));
    }
}
