package com.system.design.systemdesign.notification;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * BULKHEAD PATTERN:
 *
 * Notification runs in its own isolated thread pool (configured in application.properties).
 * max-thread-pool-size=2, queue-capacity=5
 *
 * If the pool is saturated: BulkheadFullException triggers fallback — the notification
 * is dropped with a warning. The core transfer processing thread is NEVER blocked.
 *
 * Interview talking point: "Without the bulkhead, a slow or failing notification service
 * could exhaust the thread pool shared with transfer processing — bringing down the whole app."
 */
@Component
public class NotificationDispatcher {

    private static final Logger log = LoggerFactory.getLogger(NotificationDispatcher.class);

    private final NotificationService notificationService;

    public NotificationDispatcher(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    @Bulkhead(name = "notification", type = Bulkhead.Type.THREADPOOL, fallbackMethod = "notificationFallback")
    public CompletableFuture<Void> dispatch(UUID transferId, String result) {
        return CompletableFuture.runAsync(() -> {
            log.info("[BULKHEAD] Sending notification for transfer: {} — result: {}", transferId, result);
            notificationService.send(transferId, result);
        });
    }

    public CompletableFuture<Void> notificationFallback(UUID transferId, String result, Throwable t) {
        log.warn("[BULKHEAD] Notification dropped — pool saturated or failed for transfer: {}. Cause: {}",
                transferId, t.getMessage());
        return CompletableFuture.completedFuture(null);
    }
}
