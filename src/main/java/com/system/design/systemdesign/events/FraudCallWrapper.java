package com.system.design.systemdesign.events;

import com.system.design.systemdesign.fraud.FraudService;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * CIRCUIT BREAKER + RETRY PATTERN:
 *
 * @Retry runs the innermost call — retries FraudService up to 3 times with exponential backoff.
 * @CircuitBreaker wraps the outer call — if failures exceed the threshold, opens the circuit.
 *
 * Execution order (outer → inner): CircuitBreaker → Retry → FraudService.check()
 *
 * This class is a SEPARATE BEAN from FraudCheckConsumer so that Spring AOP proxies
 * intercept the call correctly. Calling an annotated method on 'this' bypasses the proxy.
 *
 * States (configured in application.properties):
 *   CLOSED  — normal operation, calls pass through
 *   OPEN    — fast-fails for 10s after 5 consecutive failures (fallback returns PENDING_MANUAL_REVIEW)
 *   HALF_OPEN — allows 1 test call; success → CLOSED, failure → OPEN again
 */
@Component
public class FraudCallWrapper {

    private static final Logger log = LoggerFactory.getLogger(FraudCallWrapper.class);

    private final FraudService fraudService;

    public FraudCallWrapper(FraudService fraudService) {
        this.fraudService = fraudService;
    }

    @CircuitBreaker(name = "fraud", fallbackMethod = "fraudFallback")
    @Retry(name = "fraud")
    public String callWithResilience(TransferInitiatedEvent event) {
        log.info("[CIRCUIT-BREAKER][RETRY] Calling FraudService for transferId: {}", event.transferId());
        return fraudService.check(event.fromAccount(), event.toAccount());
    }

    public String fraudFallback(TransferInitiatedEvent event, Exception e) {
        log.warn("[CIRCUIT-BREAKER] Circuit OPEN — fallback activated for transferId: {}. Reason: {}",
                event.transferId(), e.getMessage());
        return "PENDING_MANUAL_REVIEW";
    }
}
