package com.system.design.systemdesign.fraud;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for FraudService — the toggle-able failure bean used to demo Circuit Breaker and Retry.
 */
class FraudServiceTest {

    private final FraudService fraudService = new FraudService();

    @Test
    void approves_normal_transfer() {
        String result = fraudService.check("ACC001", "ACC002");
        assertThat(result).isEqualTo("APPROVED");
    }

    @Test
    void rejects_blocked_account() {
        String result = fraudService.check("BLOCKED", "ACC002");
        assertThat(result).isEqualTo("REJECTED");
    }

    @Test
    void throws_when_failure_enabled() {
        fraudService.toggleFailure();
        assertThat(fraudService.isFailureEnabled()).isTrue();

        assertThatThrownBy(() -> fraudService.check("ACC001", "ACC002"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("temporarily unavailable");
    }

    @Test
    void toggle_twice_restores_normal_behavior() {
        fraudService.toggleFailure();
        fraudService.toggleFailure();
        assertThat(fraudService.isFailureEnabled()).isFalse();

        String result = fraudService.check("ACC001", "ACC002");
        assertThat(result).isEqualTo("APPROVED");
    }
}
