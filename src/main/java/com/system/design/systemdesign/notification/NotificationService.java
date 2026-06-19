package com.system.design.systemdesign.notification;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Simulates an external notification service (email/SMS).
 * Use POST /admin/toggle-notif-failure to make it throw exceptions,
 * which triggers the Bulkhead fallback in NotificationDispatcher.
 */
@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);
    private final AtomicBoolean failureEnabled = new AtomicBoolean(false);

    public void send(UUID transferId, String result) {
        if (failureEnabled.get()) {
            log.warn("[NOTIFICATION] Simulated failure for transfer: {}", transferId);
            throw new RuntimeException("Notification service temporarily unavailable");
        }
        log.info("[NOTIFICATION] Sent notification for transfer {} — result: {}", transferId, result);
    }

    public void toggleFailure() {
        boolean next = !failureEnabled.get();
        failureEnabled.set(next);
        log.info("[NOTIFICATION] Failure mode set to: {}", next);
    }

    public boolean isFailureEnabled() {
        return failureEnabled.get();
    }
}
