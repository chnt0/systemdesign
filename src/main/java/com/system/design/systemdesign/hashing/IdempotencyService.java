package com.system.design.systemdesign.hashing;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Optional;

/**
 * HASHING PATTERN: Uses SHA-256 to hash transfer parameters into a fixed-size key.
 * The key is stored in Redis with a 24h TTL to detect duplicate transfer requests.
 *
 * Interview talking points:
 * - SHA-256 is a one-way cryptographic hash — same input always produces same output
 * - Enables idempotency without storing all historical requests
 * - Redis TTL bounds storage growth
 */
@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);
    private static final String PREFIX = "idempotency:";
    private static final Duration TTL = Duration.ofHours(24);

    private final StringRedisTemplate redis;

    public IdempotencyService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Optional<String> findExisting(String fromAccount, String toAccount, BigDecimal amount) {
        String key = PREFIX + hash(fromAccount, toAccount, amount);
        String value = redis.opsForValue().get(key);
        if (value != null) {
            log.info("[HASHING] Duplicate transfer detected. Key: {} → TransferId: {}", key, value);
        }
        return Optional.ofNullable(value);
    }

    public void store(String fromAccount, String toAccount, BigDecimal amount, String transferId) {
        String key = PREFIX + hash(fromAccount, toAccount, amount);
        redis.opsForValue().set(key, transferId, TTL);
        log.info("[HASHING] Stored idempotency key: {} → {}", key, transferId);
    }

    private String hash(String fromAccount, String toAccount, BigDecimal amount) {
        try {
            String input = fromAccount + ":" + toAccount + ":" + amount.toPlainString();
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-256 not available", e);
        }
    }
}
