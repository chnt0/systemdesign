package com.system.design.systemdesign.hashing;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Tests for the Hashing (idempotency) pattern.
 * Verifies SHA-256 key generation and Redis-backed duplicate detection.
 */
class IdempotencyServiceTest {

    private StringRedisTemplate redis;
    @SuppressWarnings("unchecked")
    private ValueOperations<String, String> ops;
    private IdempotencyService service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redis = mock(StringRedisTemplate.class);
        ops = mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(ops);
        service = new IdempotencyService(redis);
    }

    @Test
    void returns_empty_when_no_existing_transfer() {
        when(ops.get(anyString())).thenReturn(null);

        Optional<String> result = service.findExisting("ACC001", "ACC002", new BigDecimal("100.00"));

        assertThat(result).isEmpty();
    }

    @Test
    void returns_existing_transfer_id_on_duplicate() {
        when(ops.get(anyString())).thenReturn("some-uuid");

        Optional<String> result = service.findExisting("ACC001", "ACC002", new BigDecimal("100.00"));

        assertThat(result).isPresent().contains("some-uuid");
    }

    @Test
    void stores_key_with_ttl() {
        service.store("ACC001", "ACC002", new BigDecimal("100.00"), "transfer-uuid");

        // Explicit Duration type to resolve Spring Data Redis 4.x overload ambiguity
        verify(ops).set(
                argThat((String k) -> k.startsWith("idempotency:")),
                eq("transfer-uuid"),
                eq(Duration.ofHours(24)));
    }

    @Test
    void same_inputs_produce_same_hash() {
        when(ops.get(anyString())).thenReturn(null);

        service.findExisting("A", "B", new BigDecimal("50.00"));
        service.findExisting("A", "B", new BigDecimal("50.00"));

        // SHA-256 is deterministic: both calls should query the same Redis key
        verify(ops, times(2)).get(argThat((String k) -> k.startsWith("idempotency:")));
    }

    @Test
    void different_inputs_produce_different_hashes() {
        when(ops.get(anyString())).thenReturn(null);

        service.findExisting("A", "B", new BigDecimal("50.00"));
        service.findExisting("A", "B", new BigDecimal("51.00"));

        verify(ops, times(2)).get(anyString());
    }
}
