package com.system.design.systemdesign.events;

import com.system.design.systemdesign.notification.NotificationDispatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * EVENT-DRIVEN: Listens to "transfer.fraud.checked" independently from ReadModelUpdaterConsumer.
 * Uses its own Kafka consumer group (notification-group) so it receives ALL messages.
 * Delegates to NotificationDispatcher which applies the Bulkhead pattern.
 */
@Component
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    private final NotificationDispatcher notificationDispatcher;

    public NotificationConsumer(NotificationDispatcher notificationDispatcher) {
        this.notificationDispatcher = notificationDispatcher;
    }

    @KafkaListener(topics = "transfer.fraud.checked", groupId = "notification-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consume(FraudCheckedEvent event) {
        log.info("[EVENT-DRIVEN] Received FraudCheckedEvent for notification: {}", event.transferId());
        notificationDispatcher.dispatch(event.transferId(), event.result())
                .exceptionally(e -> {
                    log.error("[BULKHEAD] Notification async error for {}: {}", event.transferId(), e.getMessage());
                    return null;
                });
    }
}
