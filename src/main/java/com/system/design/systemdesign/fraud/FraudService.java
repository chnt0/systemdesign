package com.system.design.systemdesign.fraud;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Simulates an external fraud detection service.
 * Use POST /admin/toggle-fraud-failure to make it throw exceptions,
 * which triggers the Circuit Breaker and Retry patterns.
 */
@Service
public class FraudService {

    private static final Logger log = LoggerFactory.getLogger(FraudService.class);
    private final AtomicBoolean failureEnabled = new AtomicBoolean(false);

    public String check(String fromAccount, String toAccount) {
        if (failureEnabled.get()) {
            log.warn("[FRAUD] Simulated failure triggered");
            throw new RuntimeException("Fraud service temporarily unavailable");
        }
        if ("BLOCKED".equals(fromAccount)) {
            log.info("[FRAUD] Account {} is blocked — REJECTED", fromAccount);
            return "REJECTED";
        }
        log.info("[FRAUD] Transfer from {} to {} — APPROVED", fromAccount, toAccount);
        return "APPROVED";
    }

    public void toggleFailure() {
        boolean next = !failureEnabled.get();
        failureEnabled.set(next);
        log.info("[FRAUD] Failure mode set to: {}", next);
    }

    public boolean isFailureEnabled() {
        return failureEnabled.get();
    }
}
