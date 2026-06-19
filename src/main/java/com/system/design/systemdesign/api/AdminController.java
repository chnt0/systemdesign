package com.system.design.systemdesign.api;

import com.system.design.systemdesign.fraud.FraudService;
import com.system.design.systemdesign.notification.NotificationService;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Demo/interview endpoints.
 * Use these to trigger failures and observe pattern behavior in logs.
 *
 * Demo script to trigger Circuit Breaker:
 *   POST /admin/toggle-fraud-failure          → enable failures
 *   POST /api/transfers (send 5 transfers)    → each attempt retries 3x, CB counts failures
 *   GET  /admin/circuit-breaker-state         → state is now OPEN
 *   (wait 10 seconds)
 *   POST /api/transfers                        → HALF_OPEN test call
 *   GET  /admin/circuit-breaker-state         → state is CLOSED (if fraud service fixed)
 */
@RestController
@RequestMapping("/admin")
public class AdminController {

    private final FraudService fraudService;
    private final NotificationService notificationService;
    private final CircuitBreakerRegistry circuitBreakerRegistry;

    public AdminController(FraudService fraudService,
                           NotificationService notificationService,
                           CircuitBreakerRegistry circuitBreakerRegistry) {
        this.fraudService = fraudService;
        this.notificationService = notificationService;
        this.circuitBreakerRegistry = circuitBreakerRegistry;
    }

    @PostMapping("/toggle-fraud-failure")
    public ResponseEntity<Map<String, Object>> toggleFraudFailure() {
        fraudService.toggleFailure();
        return ResponseEntity.ok(Map.of(
                "fraudFailureEnabled", fraudService.isFailureEnabled(),
                "message", fraudService.isFailureEnabled()
                        ? "FraudService will now throw exceptions → triggers Retry, then Circuit Breaker"
                        : "FraudService restored to normal"
        ));
    }

    @PostMapping("/toggle-notif-failure")
    public ResponseEntity<Map<String, Object>> toggleNotifFailure() {
        notificationService.toggleFailure();
        return ResponseEntity.ok(Map.of(
                "notifFailureEnabled", notificationService.isFailureEnabled(),
                "message", notificationService.isFailureEnabled()
                        ? "NotificationService will now throw exceptions → Bulkhead fallback activates"
                        : "NotificationService restored to normal"
        ));
    }

    @GetMapping("/circuit-breaker-state")
    public ResponseEntity<Map<String, Object>> circuitBreakerState() {
        CircuitBreaker cb = circuitBreakerRegistry.circuitBreaker("fraud");
        CircuitBreaker.Metrics metrics = cb.getMetrics();
        return ResponseEntity.ok(Map.of(
                "state", cb.getState().name(),
                "failureRate", metrics.getFailureRate(),
                "bufferedCalls", metrics.getNumberOfBufferedCalls(),
                "failedCalls", metrics.getNumberOfFailedCalls(),
                "explanation", switch (cb.getState()) {
                    case CLOSED -> "Normal — all calls pass through";
                    case OPEN -> "Circuit open — calls fast-fail to fallback (PENDING_MANUAL_REVIEW)";
                    case HALF_OPEN -> "Testing recovery — 1 call allowed through";
                    default -> cb.getState().name();
                }
        ));
    }
}
