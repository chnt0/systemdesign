# Banking Transfer App — System Design Concepts Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a runnable Spring Boot banking transfer application demonstrating 8 system design patterns: API Gateway, Hashing (idempotency), CQRS, Event-Driven Architecture, Circuit Breaker, Retry, Bulkhead, and overall System Design.

**Architecture:** Single Spring Boot 4.1.0 app + Docker Compose (PostgreSQL with write/read schemas, Kafka, Redis). A `POST /api/transfers` request flows through all 8 patterns in sequence — every pattern is observable in the logs.

**Tech Stack:** Spring Boot 4.1.0, Spring Data JPA, Spring Kafka, Spring Data Redis, Resilience4j 2.2.0, PostgreSQL 16, Kafka (Confluent 7.6 images), Redis 7, Mockito 5 (unit tests).

---

## File Map

| File | Responsibility |
|------|---------------|
| `docker-compose.yml` | PostgreSQL, Kafka, Zookeeper, Redis |
| `src/main/resources/schema.sql` | DDL: write_schema + read_schema tables |
| `src/main/resources/application.properties` | All config (datasource, kafka, redis, resilience4j) |
| `src/main/java/.../gateway/GatewayFilter.java` | API Gateway: logs + validates X-Client-ID header |
| `src/main/java/.../hashing/IdempotencyService.java` | SHA-256 hash → Redis; prevents duplicate transfers |
| `src/main/java/.../transfer/command/TransferCommand.java` | Immutable command record |
| `src/main/java/.../transfer/command/Transfer.java` | JPA entity → write_schema.transfers |
| `src/main/java/.../transfer/command/TransferRepository.java` | Write JPA repository |
| `src/main/java/.../transfer/command/TransferCommandHandler.java` | Write-side orchestrator (saves write+read DB, publishes event) |
| `src/main/java/.../transfer/query/TransferView.java` | JPA entity → read_schema.transfer_views |
| `src/main/java/.../transfer/query/TransferViewRepository.java` | Read JPA repository |
| `src/main/java/.../transfer/query/TransferQueryHandler.java` | Read-side query |
| `src/main/java/.../events/TransferInitiatedEvent.java` | Kafka record (transferId, fromAccount, toAccount, amount) |
| `src/main/java/.../events/FraudCheckedEvent.java` | Kafka record (transferId, result) |
| `src/main/java/.../events/TransferEventProducer.java` | Kafka publisher for both topics |
| `src/main/java/.../events/FraudCallWrapper.java` | @CircuitBreaker + @Retry on FraudService (separate bean for AOP proxy) |
| `src/main/java/.../events/FraudCheckConsumer.java` | Listens to transfer.initiated, calls FraudCallWrapper |
| `src/main/java/.../events/ReadModelUpdaterConsumer.java` | Listens to transfer.fraud.checked, updates read DB |
| `src/main/java/.../events/NotificationConsumer.java` | Listens to transfer.fraud.checked, calls NotificationDispatcher |
| `src/main/java/.../notification/NotificationDispatcher.java` | @Bulkhead wrapping NotificationService (separate bean for AOP proxy) |
| `src/main/java/.../fraud/FraudService.java` | Fraud check with toggleable failure (AtomicBoolean) |
| `src/main/java/.../notification/NotificationService.java` | Notification send with toggleable failure (AtomicBoolean) |
| `src/main/java/.../config/KafkaConfig.java` | Topic beans |
| `src/main/java/.../api/TransferController.java` | POST /api/transfers, GET /api/transfers/{id} |
| `src/main/java/.../api/AdminController.java` | Toggle failures, CB state |
| `src/test/java/.../fraud/FraudServiceTest.java` | Unit tests |
| `src/test/java/.../hashing/IdempotencyServiceTest.java` | Unit tests |
| `src/test/java/.../gateway/GatewayFilterTest.java` | Unit tests |
| `src/test/java/.../transfer/command/TransferCommandHandlerTest.java` | Unit tests |

**Package prefix for all files:** `com.system.design.systemdesign`

---

## Task 1: Infrastructure — docker-compose.yml + schema.sql

**Files:**
- Create: `docker-compose.yml`
- Create: `src/main/resources/schema.sql`

- [ ] **Step 1: Create docker-compose.yml**

```yaml
services:
  postgres:
    image: postgres:16
    ports:
      - "5432:5432"
    environment:
      POSTGRES_DB: bankingdb
      POSTGRES_USER: banking
      POSTGRES_PASSWORD: banking

  zookeeper:
    image: confluentinc/cp-zookeeper:7.6.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka:
    image: confluentinc/cp-kafka:7.6.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  redis:
    image: redis:7
    ports:
      - "6379:6379"
```

- [ ] **Step 2: Create src/main/resources/schema.sql**

```sql
CREATE SCHEMA IF NOT EXISTS write_schema;
CREATE SCHEMA IF NOT EXISTS read_schema;

CREATE TABLE IF NOT EXISTS write_schema.transfers (
    id           UUID         PRIMARY KEY,
    from_account VARCHAR(20)  NOT NULL,
    to_account   VARCHAR(20)  NOT NULL,
    amount       DECIMAL(15,2) NOT NULL,
    status       VARCHAR(30)  NOT NULL,
    created_at   TIMESTAMP    NOT NULL
);

CREATE TABLE IF NOT EXISTS read_schema.transfer_views (
    id           UUID         PRIMARY KEY,
    from_account VARCHAR(20),
    to_account   VARCHAR(20),
    amount       DECIMAL(15,2),
    status       VARCHAR(30),
    fraud_result VARCHAR(30),
    updated_at   TIMESTAMP
);
```

- [ ] **Step 3: Start infrastructure and verify it's up**

```bash
docker-compose up -d
docker-compose ps
```

Expected: all 4 services show `Up` or `running`.

- [ ] **Step 4: Verify PostgreSQL schemas were NOT created yet**
(schema.sql runs at app startup, not here)

```bash
docker exec -it systemdesign-postgres-1 psql -U banking -d bankingdb -c "\dn"
```

Expected: only `public` schema. The `write_schema` and `read_schema` will be created when the app starts.

- [ ] **Step 5: Commit**

```bash
git init
git add docker-compose.yml src/main/resources/schema.sql
git commit -m "feat: add docker-compose infrastructure and DB schema"
```

---

## Task 2: pom.xml — Add Dependencies

**Files:**
- Modify: `pom.xml`

- [ ] **Step 1: Add all required dependencies inside `<dependencies>`**

Replace the existing `<dependencies>` block in `pom.xml` with:

```xml
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>

    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-jpa</artifactId>
    </dependency>

    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka</artifactId>
    </dependency>

    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>

    <dependency>
        <groupId>io.github.resilience4j</groupId>
        <artifactId>resilience4j-spring-boot3</artifactId>
        <version>2.2.0</version>
    </dependency>

    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-aop</artifactId>
    </dependency>

    <dependency>
        <groupId>org.postgresql</groupId>
        <artifactId>postgresql</artifactId>
        <scope>runtime</scope>
    </dependency>

    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-test</artifactId>
        <scope>test</scope>
    </dependency>

    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka-test</artifactId>
        <scope>test</scope>
    </dependency>
</dependencies>
```

- [ ] **Step 2: Verify the build compiles (infrastructure must be running)**

```bash
mvn clean compile -q
```

Expected: `BUILD SUCCESS` with no errors.

- [ ] **Step 3: Commit**

```bash
git add pom.xml
git commit -m "feat: add web, jpa, kafka, redis, resilience4j, postgresql dependencies"
```

---

## Task 3: application.properties — Full Configuration

**Files:**
- Modify: `src/main/resources/application.properties`

- [ ] **Step 1: Replace the empty application.properties with full config**

```properties
# ── App ──────────────────────────────────────────────
spring.application.name=SystemDesign

# ── PostgreSQL ───────────────────────────────────────
spring.datasource.url=jdbc:postgresql://localhost:5432/bankingdb
spring.datasource.username=banking
spring.datasource.password=banking
spring.datasource.driver-class-name=org.postgresql.Driver

# Run schema.sql on startup to create write_schema and read_schema
spring.sql.init.mode=always
spring.jpa.hibernate.ddl-auto=none
spring.jpa.defer-datasource-initialization=true
spring.jpa.properties.hibernate.default_schema=write_schema

# ── Kafka ────────────────────────────────────────────
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer
spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer
spring.kafka.consumer.auto-offset-reset=earliest
spring.kafka.consumer.properties.spring.json.trusted.packages=com.system.design.systemdesign.events

# ── Redis ────────────────────────────────────────────
spring.data.redis.host=localhost
spring.data.redis.port=6379

# ── Resilience4j — Circuit Breaker ───────────────────
# CLOSED → OPEN after 5 failures in sliding window
# OPEN for 10 seconds, then moves to HALF_OPEN
# HALF_OPEN: allows 1 test call
resilience4j.circuitbreaker.instances.fraud.sliding-window-size=5
resilience4j.circuitbreaker.instances.fraud.wait-duration-in-open-state=10s
resilience4j.circuitbreaker.instances.fraud.permitted-number-of-calls-in-half-open-state=1
resilience4j.circuitbreaker.instances.fraud.failure-rate-threshold=100

# ── Resilience4j — Retry ─────────────────────────────
# 3 attempts: 500ms → 1000ms → 2000ms (exponential backoff)
resilience4j.retry.instances.fraud.max-attempts=3
resilience4j.retry.instances.fraud.wait-duration=500ms
resilience4j.retry.instances.fraud.enable-exponential-backoff=true
resilience4j.retry.instances.fraud.exponential-backoff-multiplier=2

# ── Resilience4j — Bulkhead (Thread Pool) ────────────
# Notification gets its own isolated thread pool
# If pool is full, BulkheadFullException is thrown → fallback logs warning
resilience4j.thread-pool-bulkhead.instances.notification.max-thread-pool-size=2
resilience4j.thread-pool-bulkhead.instances.notification.core-thread-pool-size=1
resilience4j.thread-pool-bulkhead.instances.notification.queue-capacity=5

# ── Logging ──────────────────────────────────────────
logging.level.com.system.design=INFO
```

- [ ] **Step 2: Verify compile still passes**

```bash
mvn clean compile -q
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 3: Commit**

```bash
git add src/main/resources/application.properties
git commit -m "feat: add full application configuration for all infrastructure"
```

---

## Task 4: Domain Events

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/events/TransferInitiatedEvent.java`
- Create: `src/main/java/com/system/design/systemdesign/events/FraudCheckedEvent.java`

These are the Kafka message payloads. Plain Java records — no Spring annotations needed.

- [ ] **Step 1: Create TransferInitiatedEvent.java**

```java
package com.system.design.systemdesign.events;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * EVENT-DRIVEN: Published to Kafka topic "transfer.initiated" after a transfer is persisted.
 * Consumed by FraudCheckConsumer. Decouples the write side from fraud checking.
 */
public record TransferInitiatedEvent(
        UUID transferId,
        String fromAccount,
        String toAccount,
        BigDecimal amount
) {}
```

- [ ] **Step 2: Create FraudCheckedEvent.java**

```java
package com.system.design.systemdesign.events;

import java.util.UUID;

/**
 * EVENT-DRIVEN: Published to Kafka topic "transfer.fraud.checked" after fraud check completes.
 * Consumed by ReadModelUpdaterConsumer and NotificationConsumer independently.
 * result values: "APPROVED", "REJECTED", "PENDING_MANUAL_REVIEW"
 */
public record FraudCheckedEvent(
        UUID transferId,
        String result
) {}
```

- [ ] **Step 3: Compile**

```bash
mvn clean compile -q
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 4: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/events/
git commit -m "feat: add TransferInitiatedEvent and FraudCheckedEvent domain events"
```

---

## Task 5: FraudService + NotificationService (Toggleable Failure Beans)

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/fraud/FraudService.java`
- Create: `src/main/java/com/system/design/systemdesign/notification/NotificationService.java`
- Create: `src/test/java/com/system/design/systemdesign/fraud/FraudServiceTest.java`

- [ ] **Step 1: Write the failing test for FraudService**

Create `src/test/java/com/system/design/systemdesign/fraud/FraudServiceTest.java`:

```java
package com.system.design.systemdesign.fraud;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class FraudServiceTest {

    private FraudService service;

    @BeforeEach
    void setUp() {
        service = new FraudService();
    }

    @Test
    void check_returnsApproved_forNormalAccounts() {
        assertEquals("APPROVED", service.check("ACC001", "ACC002"));
    }

    @Test
    void check_returnsRejected_forBlockedSourceAccount() {
        assertEquals("REJECTED", service.check("BLOCKED", "ACC002"));
    }

    @Test
    void check_throwsRuntimeException_whenFailureIsEnabled() {
        service.toggleFailure();
        assertThrows(RuntimeException.class, () -> service.check("ACC001", "ACC002"));
    }

    @Test
    void toggleFailure_flipsTheFailureFlag() {
        assertFalse(service.isFailureEnabled());
        service.toggleFailure();
        assertTrue(service.isFailureEnabled());
        service.toggleFailure();
        assertFalse(service.isFailureEnabled());
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

```bash
mvn test -pl . -Dtest=FraudServiceTest -q 2>&1 | tail -5
```

Expected: `FAIL` — `FraudService` does not exist yet.

- [ ] **Step 3: Create FraudService.java**

```java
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
```

- [ ] **Step 4: Create NotificationService.java**

```java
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
```

- [ ] **Step 5: Run tests to verify they pass**

```bash
mvn test -pl . -Dtest=FraudServiceTest -q 2>&1 | tail -5
```

Expected: `Tests run: 4, Failures: 0, Errors: 0, Skipped: 0`.

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/fraud/ \
        src/main/java/com/system/design/systemdesign/notification/ \
        src/test/java/com/system/design/systemdesign/fraud/
git commit -m "feat: add FraudService and NotificationService with toggleable failure"
```

---

## Task 6: Hashing — IdempotencyService (SHA-256 + Redis)

**Definition: Hashing** maps input data of any size to a fixed-size output deterministically.
Here, SHA-256(fromAccount:toAccount:amount) produces a unique fingerprint for each transfer.
Stored in Redis with a 24h TTL. If the same transfer is submitted twice, it returns the cached result without re-processing.

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/hashing/IdempotencyService.java`
- Create: `src/test/java/com/system/design/systemdesign/hashing/IdempotencyServiceTest.java`

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/system/design/systemdesign/hashing/IdempotencyServiceTest.java`:

```java
package com.system.design.systemdesign.hashing;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class IdempotencyServiceTest {

    @Mock
    private StringRedisTemplate redis;

    @Mock
    private ValueOperations<String, String> valueOps;

    private IdempotencyService service;

    @BeforeEach
    void setUp() {
        when(redis.opsForValue()).thenReturn(valueOps);
        service = new IdempotencyService(redis);
    }

    @Test
    void findExisting_returnsEmpty_whenKeyNotInRedis() {
        when(valueOps.get(anyString())).thenReturn(null);

        Optional<String> result = service.findExisting("ACC001", "ACC002", new BigDecimal("100.00"));

        assertTrue(result.isEmpty());
    }

    @Test
    void findExisting_returnsTransferId_whenKeyExists() {
        when(valueOps.get(anyString())).thenReturn("existing-transfer-id");

        Optional<String> result = service.findExisting("ACC001", "ACC002", new BigDecimal("100.00"));

        assertEquals("existing-transfer-id", result.get());
    }

    @Test
    void store_setsRedisKeyWithTwentyFourHourTTL() {
        service.store("ACC001", "ACC002", new BigDecimal("100.00"), "my-transfer-id");

        verify(valueOps).set(anyString(), eq("my-transfer-id"), eq(Duration.ofHours(24)));
    }

    @Test
    void findExisting_producesSameHash_forSameInputs() {
        when(valueOps.get(anyString())).thenReturn(null);
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);

        service.findExisting("ACC001", "ACC002", new BigDecimal("100.00"));
        service.findExisting("ACC001", "ACC002", new BigDecimal("100.00"));

        verify(valueOps, times(2)).get(keyCaptor.capture());
        assertEquals(keyCaptor.getAllValues().get(0), keyCaptor.getAllValues().get(1));
    }

    @Test
    void findExisting_producesDifferentHash_forDifferentAmounts() {
        when(valueOps.get(anyString())).thenReturn(null);
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);

        service.findExisting("ACC001", "ACC002", new BigDecimal("100.00"));
        service.findExisting("ACC001", "ACC002", new BigDecimal("200.00"));

        verify(valueOps, times(2)).get(keyCaptor.capture());
        assertNotEquals(keyCaptor.getAllValues().get(0), keyCaptor.getAllValues().get(1));
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

```bash
mvn test -pl . -Dtest=IdempotencyServiceTest -q 2>&1 | tail -5
```

Expected: `FAIL` — `IdempotencyService` does not exist yet.

- [ ] **Step 3: Create IdempotencyService.java**

```java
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
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
mvn test -pl . -Dtest=IdempotencyServiceTest -q 2>&1 | tail -5
```

Expected: `Tests run: 5, Failures: 0, Errors: 0, Skipped: 0`.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/hashing/ \
        src/test/java/com/system/design/systemdesign/hashing/
git commit -m "feat: add IdempotencyService with SHA-256 hashing and Redis TTL"
```

---

## Task 7: CQRS — Write Side (Transfer entity + command + handler)

**Definition: CQRS** separates reads and writes into distinct models. Commands mutate state and are persisted to the write model. Queries never mutate state and read from a separate read model optimized for display.

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/transfer/command/TransferCommand.java`
- Create: `src/main/java/com/system/design/systemdesign/transfer/command/Transfer.java`
- Create: `src/main/java/com/system/design/systemdesign/transfer/command/TransferRepository.java`
- Create: `src/main/java/com/system/design/systemdesign/transfer/command/TransferCommandHandler.java`
- Create: `src/test/java/com/system/design/systemdesign/transfer/command/TransferCommandHandlerTest.java`

- [ ] **Step 1: Create TransferCommand.java**

```java
package com.system.design.systemdesign.transfer.command;

import java.math.BigDecimal;

/**
 * CQRS COMMAND: Immutable intent to create a transfer.
 * Commands describe WHAT should happen, not how.
 */
public record TransferCommand(String fromAccount, String toAccount, BigDecimal amount) {}
```

- [ ] **Step 2: Create Transfer.java (write-side JPA entity)**

```java
package com.system.design.systemdesign.transfer.command;

import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

/**
 * CQRS WRITE MODEL: The authoritative record of a transfer.
 * Persisted to write_schema.transfers. Never read by query endpoints.
 */
@Entity
@Table(name = "transfers", schema = "write_schema")
public class Transfer {

    @Id
    private UUID id;
    private String fromAccount;
    private String toAccount;
    private BigDecimal amount;
    private String status;
    private LocalDateTime createdAt;

    protected Transfer() {}

    public Transfer(UUID id, String fromAccount, String toAccount,
                    BigDecimal amount, String status, LocalDateTime createdAt) {
        this.id = id;
        this.fromAccount = fromAccount;
        this.toAccount = toAccount;
        this.amount = amount;
        this.status = status;
        this.createdAt = createdAt;
    }

    public UUID getId() { return id; }
    public String getFromAccount() { return fromAccount; }
    public String getToAccount() { return toAccount; }
    public BigDecimal getAmount() { return amount; }
    public String getStatus() { return status; }
    public LocalDateTime getCreatedAt() { return createdAt; }
}
```

- [ ] **Step 3: Create TransferRepository.java**

```java
package com.system.design.systemdesign.transfer.command;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface TransferRepository extends JpaRepository<Transfer, UUID> {}
```

- [ ] **Step 4: Write the failing test for TransferCommandHandler**

Create `src/test/java/com/system/design/systemdesign/transfer/command/TransferCommandHandlerTest.java`:

```java
package com.system.design.systemdesign.transfer.command;

import com.system.design.systemdesign.events.TransferEventProducer;
import com.system.design.systemdesign.events.TransferInitiatedEvent;
import com.system.design.systemdesign.hashing.IdempotencyService;
import com.system.design.systemdesign.transfer.query.TransferView;
import com.system.design.systemdesign.transfer.query.TransferViewRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TransferCommandHandlerTest {

    @Mock TransferRepository transferRepository;
    @Mock TransferViewRepository viewRepository;
    @Mock TransferEventProducer eventProducer;
    @Mock IdempotencyService idempotencyService;
    @InjectMocks TransferCommandHandler handler;

    @Test
    void handle_returnsDuplicate_whenIdempotencyKeyAlreadyExists() {
        TransferCommand cmd = new TransferCommand("ACC001", "ACC002", new BigDecimal("500.00"));
        when(idempotencyService.findExisting("ACC001", "ACC002", new BigDecimal("500.00")))
                .thenReturn(Optional.of("00000000-0000-0000-0000-000000000001"));

        TransferCommandHandler.TransferResult result = handler.handle(cmd);

        assertEquals("DUPLICATE", result.status());
        assertEquals(UUID.fromString("00000000-0000-0000-0000-000000000001"), result.transferId());
        verify(transferRepository, never()).save(any());
        verify(eventProducer, never()).publishTransferInitiated(any());
    }

    @Test
    void handle_savesTransferAndPublishesEvent_whenNewTransfer() {
        TransferCommand cmd = new TransferCommand("ACC001", "ACC002", new BigDecimal("500.00"));
        when(idempotencyService.findExisting(anyString(), anyString(), any()))
                .thenReturn(Optional.empty());
        when(transferRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(viewRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        TransferCommandHandler.TransferResult result = handler.handle(cmd);

        assertEquals("INITIATED", result.status());
        assertNotNull(result.transferId());

        ArgumentCaptor<TransferInitiatedEvent> eventCaptor = ArgumentCaptor.forClass(TransferInitiatedEvent.class);
        verify(eventProducer).publishTransferInitiated(eventCaptor.capture());
        assertEquals("ACC001", eventCaptor.getValue().fromAccount());
        assertEquals(new BigDecimal("500.00"), eventCaptor.getValue().amount());
    }

    @Test
    void handle_storesIdempotencyKey_afterSavingTransfer() {
        TransferCommand cmd = new TransferCommand("ACC001", "ACC002", new BigDecimal("500.00"));
        when(idempotencyService.findExisting(anyString(), anyString(), any()))
                .thenReturn(Optional.empty());
        when(transferRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(viewRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        TransferCommandHandler.TransferResult result = handler.handle(cmd);

        verify(idempotencyService).store(eq("ACC001"), eq("ACC002"), eq(new BigDecimal("500.00")),
                eq(result.transferId().toString()));
    }
}
```

- [ ] **Step 5: Run test to verify it fails (TransferCommandHandler missing)**

```bash
mvn test -pl . -Dtest=TransferCommandHandlerTest -q 2>&1 | tail -5
```

Expected: `FAIL` — compile error or class not found.

- [ ] **Step 6: Create TransferCommandHandler.java**

```java
package com.system.design.systemdesign.transfer.command;

import com.system.design.systemdesign.events.TransferEventProducer;
import com.system.design.systemdesign.events.TransferInitiatedEvent;
import com.system.design.systemdesign.hashing.IdempotencyService;
import com.system.design.systemdesign.transfer.query.TransferView;
import com.system.design.systemdesign.transfer.query.TransferViewRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

/**
 * CQRS COMMAND HANDLER: Handles the TransferCommand.
 *
 * Write flow:
 *  1. Idempotency check (Hashing pattern)
 *  2. Persist to write_schema.transfers
 *  3. Create initial read_schema.transfer_views entry (pragmatic: avoids extra Kafka consumer)
 *  4. Store idempotency key in Redis
 *  5. Publish TransferInitiatedEvent to Kafka (Event-Driven pattern)
 *
 * Note: In strict CQRS, step 3 would be handled by a Kafka consumer — the read model
 * would only update via events (eventual consistency). This is a pragmatic simplification
 * for demo clarity; the read model update via FraudCheckedEvent still demonstrates CQRS.
 */
@Service
public class TransferCommandHandler {

    private static final Logger log = LoggerFactory.getLogger(TransferCommandHandler.class);

    private final TransferRepository transferRepository;
    private final TransferViewRepository viewRepository;
    private final TransferEventProducer eventProducer;
    private final IdempotencyService idempotencyService;

    public TransferCommandHandler(TransferRepository transferRepository,
                                   TransferViewRepository viewRepository,
                                   TransferEventProducer eventProducer,
                                   IdempotencyService idempotencyService) {
        this.transferRepository = transferRepository;
        this.viewRepository = viewRepository;
        this.eventProducer = eventProducer;
        this.idempotencyService = idempotencyService;
    }

    @Transactional
    public TransferResult handle(TransferCommand command) {
        // HASHING: Check for duplicate transfer
        Optional<String> existing = idempotencyService.findExisting(
                command.fromAccount(), command.toAccount(), command.amount());
        if (existing.isPresent()) {
            log.info("[CQRS] Duplicate transfer rejected. TransferId: {}", existing.get());
            return new TransferResult(UUID.fromString(existing.get()), "DUPLICATE");
        }

        UUID id = UUID.randomUUID();

        // CQRS WRITE SIDE: Persist to write DB (authoritative source of truth)
        Transfer transfer = new Transfer(id, command.fromAccount(), command.toAccount(),
                command.amount(), "INITIATED", LocalDateTime.now());
        transferRepository.save(transfer);
        log.info("[CQRS] Transfer saved to write DB. Id: {}", id);

        // CQRS READ SIDE: Initialize read model (status will be updated via Kafka event)
        TransferView view = new TransferView(id, command.fromAccount(), command.toAccount(),
                command.amount(), "INITIATED", null, LocalDateTime.now());
        viewRepository.save(view);
        log.info("[CQRS] Transfer view initialized in read DB. Id: {}", id);

        // HASHING: Store idempotency key
        idempotencyService.store(command.fromAccount(), command.toAccount(), command.amount(), id.toString());

        // EVENT-DRIVEN: Publish event — fraud check and notification happen asynchronously
        eventProducer.publishTransferInitiated(
                new TransferInitiatedEvent(id, command.fromAccount(), command.toAccount(), command.amount()));

        return new TransferResult(id, "INITIATED");
    }

    public record TransferResult(UUID transferId, String status) {}
}
```

- [ ] **Step 7: Run tests to verify they pass**

```bash
mvn test -pl . -Dtest=TransferCommandHandlerTest -q 2>&1 | tail -5
```

Expected: `Tests run: 3, Failures: 0, Errors: 0, Skipped: 0`.

- [ ] **Step 8: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/transfer/command/ \
        src/test/java/com/system/design/systemdesign/transfer/command/
git commit -m "feat: add CQRS write side — TransferCommand, Transfer entity, TransferCommandHandler"
```

---

## Task 8: CQRS — Read Side (TransferView entity + query handler)

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/transfer/query/TransferView.java`
- Create: `src/main/java/com/system/design/systemdesign/transfer/query/TransferViewRepository.java`
- Create: `src/main/java/com/system/design/systemdesign/transfer/query/TransferQueryHandler.java`

- [ ] **Step 1: Create TransferView.java (read-side JPA entity)**

```java
package com.system.design.systemdesign.transfer.query;

import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

/**
 * CQRS READ MODEL: A denormalized view of a transfer, optimized for display.
 * Updated exclusively via Kafka events — never written directly by command handlers
 * (except for initial creation, as a pragmatic simplification).
 * Lives in read_schema.transfer_views.
 */
@Entity
@Table(name = "transfer_views", schema = "read_schema")
public class TransferView {

    @Id
    private UUID id;
    private String fromAccount;
    private String toAccount;
    private BigDecimal amount;
    private String status;
    private String fraudResult;
    private LocalDateTime updatedAt;

    protected TransferView() {}

    public TransferView(UUID id, String fromAccount, String toAccount, BigDecimal amount,
                        String status, String fraudResult, LocalDateTime updatedAt) {
        this.id = id;
        this.fromAccount = fromAccount;
        this.toAccount = toAccount;
        this.amount = amount;
        this.status = status;
        this.fraudResult = fraudResult;
        this.updatedAt = updatedAt;
    }

    public UUID getId() { return id; }
    public String getFromAccount() { return fromAccount; }
    public String getToAccount() { return toAccount; }
    public BigDecimal getAmount() { return amount; }
    public String getStatus() { return status; }
    public String getFraudResult() { return fraudResult; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }

    public void setStatus(String status) { this.status = status; }
    public void setFraudResult(String fraudResult) { this.fraudResult = fraudResult; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
```

- [ ] **Step 2: Create TransferViewRepository.java**

```java
package com.system.design.systemdesign.transfer.query;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface TransferViewRepository extends JpaRepository<TransferView, UUID> {}
```

- [ ] **Step 3: Create TransferQueryHandler.java**

```java
package com.system.design.systemdesign.transfer.query;

import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;

/**
 * CQRS QUERY HANDLER: Reads transfer state from the read model only.
 * Never touches the write DB. Never modifies state.
 * The read model is eventually consistent — it may lag behind the write model
 * by the time Kafka events propagate and the read DB is updated.
 *
 * Interview talking point: "If you call GET immediately after POST, you might see
 * status=INITIATED even though fraud check already completed. This is eventual consistency."
 */
@Service
public class TransferQueryHandler {

    private final TransferViewRepository viewRepository;

    public TransferQueryHandler(TransferViewRepository viewRepository) {
        this.viewRepository = viewRepository;
    }

    public Optional<TransferView> findById(UUID id) {
        return viewRepository.findById(id);
    }
}
```

- [ ] **Step 4: Compile**

```bash
mvn clean compile -q
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/transfer/query/
git commit -m "feat: add CQRS read side — TransferView entity, TransferViewRepository, TransferQueryHandler"
```

---

## Task 9: Kafka — Config + Event Producer

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/config/KafkaConfig.java`
- Create: `src/main/java/com/system/design/systemdesign/events/TransferEventProducer.java`

- [ ] **Step 1: Create KafkaConfig.java**

```java
package com.system.design.systemdesign.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares Kafka topics. Spring Boot's KafkaAdmin will create these topics
 * on startup if they do not already exist.
 */
@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic transferInitiatedTopic() {
        return TopicBuilder.name("transfer.initiated")
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic transferFraudCheckedTopic() {
        return TopicBuilder.name("transfer.fraud.checked")
                .partitions(1)
                .replicas(1)
                .build();
    }
}
```

- [ ] **Step 2: Create TransferEventProducer.java**

```java
package com.system.design.systemdesign.events;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * EVENT-DRIVEN: Publishes domain events to Kafka topics.
 * The producer does not know who will consume these events — loose coupling is the point.
 *
 * Interview talking point: "Publishing to Kafka decouples the transfer write path
 * from fraud checking and notification. Each consumer can scale independently."
 */
@Component
public class TransferEventProducer {

    private static final Logger log = LoggerFactory.getLogger(TransferEventProducer.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public TransferEventProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishTransferInitiated(TransferInitiatedEvent event) {
        log.info("[EVENT-DRIVEN] Publishing to transfer.initiated — transferId: {}", event.transferId());
        kafkaTemplate.send("transfer.initiated", event.transferId().toString(), event);
    }

    public void publishFraudChecked(FraudCheckedEvent event) {
        log.info("[EVENT-DRIVEN] Publishing to transfer.fraud.checked — transferId: {}, result: {}",
                event.transferId(), event.result());
        kafkaTemplate.send("transfer.fraud.checked", event.transferId().toString(), event);
    }
}
```

- [ ] **Step 3: Compile**

```bash
mvn clean compile -q
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 4: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/config/ \
        src/main/java/com/system/design/systemdesign/events/TransferEventProducer.java
git commit -m "feat: add Kafka topic config and TransferEventProducer"
```

---

## Task 10: Circuit Breaker + Retry — FraudCallWrapper + FraudCheckConsumer

**Definition: Circuit Breaker** monitors failures to a dependency. After a threshold it "opens" (fast-fails without calling the service) to prevent cascading failures. After a cooldown it enters HALF_OPEN to test recovery.

**Definition: Retry** re-attempts a failed call with exponential backoff before giving up. Combined with CB: retries happen inside the CB, so consecutive failures across retries count toward the CB threshold.

**Why separate `FraudCallWrapper`?** Spring AOP proxies only intercept calls made through the proxy (i.e., from *outside* the bean). If `FraudCheckConsumer` called its own `@CircuitBreaker` method internally, the proxy would be bypassed and Resilience4j would not activate. `FraudCallWrapper` is a separate bean, so the call goes through its proxy.

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/events/FraudCallWrapper.java`
- Create: `src/main/java/com/system/design/systemdesign/events/FraudCheckConsumer.java`

- [ ] **Step 1: Create FraudCallWrapper.java**

```java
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
```

- [ ] **Step 2: Create FraudCheckConsumer.java**

```java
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
```

- [ ] **Step 3: Compile**

```bash
mvn clean compile -q
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 4: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/events/FraudCallWrapper.java \
        src/main/java/com/system/design/systemdesign/events/FraudCheckConsumer.java
git commit -m "feat: add Circuit Breaker and Retry via FraudCallWrapper and FraudCheckConsumer"
```

---

## Task 11: Bulkhead — NotificationDispatcher + Consumers

**Definition: Bulkhead** isolates resources so failure in one part of the system cannot exhaust resources in another. Named after watertight compartments in a ship hull. Here, the notification thread pool is isolated — if it fills up or fails, the core transfer thread pool is unaffected.

**Why separate `NotificationDispatcher`?** Same AOP proxy reason as FraudCallWrapper — `@Bulkhead` must be called through the Spring proxy from an external bean.

`@Bulkhead(type = THREADPOOL)` requires the method to return `CompletableFuture<>`. Resilience4j submits the work to a dedicated thread pool and returns immediately. If the pool is saturated, `BulkheadFullException` triggers the fallback.

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/notification/NotificationDispatcher.java`
- Create: `src/main/java/com/system/design/systemdesign/events/ReadModelUpdaterConsumer.java`
- Create: `src/main/java/com/system/design/systemdesign/events/NotificationConsumer.java`

- [ ] **Step 1: Create NotificationDispatcher.java**

```java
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
```

- [ ] **Step 2: Create ReadModelUpdaterConsumer.java**

```java
package com.system.design.systemdesign.events;

import com.system.design.systemdesign.transfer.query.TransferViewRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * CQRS: Updates the read model when a fraud result arrives.
 * This is the only place that writes to read_schema.transfer_views after initial creation.
 * Demonstrates eventual consistency: the read model lags behind the write model
 * until this consumer processes the Kafka event.
 */
@Component
public class ReadModelUpdaterConsumer {

    private static final Logger log = LoggerFactory.getLogger(ReadModelUpdaterConsumer.class);

    private final TransferViewRepository viewRepository;

    public ReadModelUpdaterConsumer(TransferViewRepository viewRepository) {
        this.viewRepository = viewRepository;
    }

    @KafkaListener(topics = "transfer.fraud.checked", groupId = "read-model-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consume(FraudCheckedEvent event) {
        log.info("[CQRS] Updating read model for transfer: {} — fraud result: {}",
                event.transferId(), event.result());
        viewRepository.findById(event.transferId()).ifPresent(view -> {
            view.setStatus(event.result());
            view.setFraudResult(event.result());
            view.setUpdatedAt(LocalDateTime.now());
            viewRepository.save(view);
            log.info("[CQRS] Read model updated. TransferId: {}, status: {}", event.transferId(), event.result());
        });
    }
}
```

- [ ] **Step 3: Create NotificationConsumer.java**

```java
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
```

- [ ] **Step 4: Compile**

```bash
mvn clean compile -q
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/notification/NotificationDispatcher.java \
        src/main/java/com/system/design/systemdesign/events/ReadModelUpdaterConsumer.java \
        src/main/java/com/system/design/systemdesign/events/NotificationConsumer.java
git commit -m "feat: add Bulkhead via NotificationDispatcher, ReadModelUpdater and NotificationConsumer"
```

---

## Task 12: API Gateway Filter

**Definition: API Gateway** is a single entry point that handles cross-cutting concerns (authentication, logging, routing, rate limiting) before requests reach backend services. Clients talk to one URL regardless of how many services exist behind it.

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/gateway/GatewayFilter.java`
- Create: `src/test/java/com/system/design/systemdesign/gateway/GatewayFilterTest.java`

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/system/design/systemdesign/gateway/GatewayFilterTest.java`:

```java
package com.system.design.systemdesign.gateway;

import jakarta.servlet.FilterChain;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

class GatewayFilterTest {

    private GatewayFilter filter;

    @BeforeEach
    void setUp() {
        filter = new GatewayFilter();
    }

    @Test
    void returns400_whenXClientIdHeaderIsMissing() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/transfers");
        MockHttpServletResponse response = new MockHttpServletResponse();
        FilterChain chain = mock(FilterChain.class);

        filter.doFilterInternal(request, response, chain);

        assertEquals(400, response.getStatus());
        verify(chain, never()).doFilter(any(), any());
    }

    @Test
    void passesThrough_whenXClientIdHeaderIsPresent() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/api/transfers");
        request.addHeader("X-Client-ID", "mobile-app");
        MockHttpServletResponse response = new MockHttpServletResponse();
        FilterChain chain = mock(FilterChain.class);

        filter.doFilterInternal(request, response, chain);

        verify(chain).doFilter(request, response);
    }

    @Test
    void skipsHeaderCheck_forAdminEndpoints() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/admin/toggle-fraud-failure");
        MockHttpServletResponse response = new MockHttpServletResponse();
        FilterChain chain = mock(FilterChain.class);

        filter.doFilterInternal(request, response, chain);

        verify(chain).doFilter(request, response);
        assertEquals(200, response.getStatus());
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

```bash
mvn test -pl . -Dtest=GatewayFilterTest -q 2>&1 | tail -5
```

Expected: `FAIL` — `GatewayFilter` does not exist yet.

- [ ] **Step 3: Create GatewayFilter.java**

```java
package com.system.design.systemdesign.gateway;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/**
 * API GATEWAY PATTERN: Single entry point for all API requests.
 *
 * Responsibilities handled here (cross-cutting concerns):
 *  1. Request/response logging
 *  2. Client authentication via X-Client-ID header
 *
 * In a production system this would be a separate service (e.g. Spring Cloud Gateway,
 * AWS API Gateway, Kong). Here it's implemented as a servlet filter for simplicity.
 *
 * Interview talking point: "The gateway decouples clients from backend topology.
 * You can add rate limiting, auth, SSL termination, and routing here without
 * touching any business logic."
 */
@Component
public class GatewayFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(GatewayFilter.class);

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {

        String uri = request.getRequestURI();
        String method = request.getMethod();
        String clientId = request.getHeader("X-Client-ID");

        log.info("[API-GATEWAY] → {} {} | X-Client-ID: {}", method, uri, clientId);

        // Admin endpoints bypass client authentication (internal tooling)
        if (uri.startsWith("/admin")) {
            filterChain.doFilter(request, response);
            return;
        }

        if (clientId == null || clientId.isBlank()) {
            log.warn("[API-GATEWAY] Rejected request — missing X-Client-ID header. URI: {}", uri);
            response.sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing required header: X-Client-ID");
            return;
        }

        filterChain.doFilter(request, response);
        log.info("[API-GATEWAY] ← {} {} | Response status: {}", method, uri, response.getStatus());
    }
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
mvn test -pl . -Dtest=GatewayFilterTest -q 2>&1 | tail -5
```

Expected: `Tests run: 3, Failures: 0, Errors: 0, Skipped: 0`.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/gateway/ \
        src/test/java/com/system/design/systemdesign/gateway/
git commit -m "feat: add API Gateway filter with X-Client-ID validation and request logging"
```

---

## Task 13: REST API — TransferController + AdminController

**Files:**
- Create: `src/main/java/com/system/design/systemdesign/api/TransferController.java`
- Create: `src/main/java/com/system/design/systemdesign/api/AdminController.java`

- [ ] **Step 1: Create TransferController.java**

```java
package com.system.design.systemdesign.api;

import com.system.design.systemdesign.transfer.command.TransferCommand;
import com.system.design.systemdesign.transfer.command.TransferCommandHandler;
import com.system.design.systemdesign.transfer.query.TransferQueryHandler;
import com.system.design.systemdesign.transfer.query.TransferView;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/transfers")
public class TransferController {

    private final TransferCommandHandler commandHandler;
    private final TransferQueryHandler queryHandler;

    public TransferController(TransferCommandHandler commandHandler,
                               TransferQueryHandler queryHandler) {
        this.commandHandler = commandHandler;
        this.queryHandler = queryHandler;
    }

    /**
     * SYSTEM DESIGN entry point. This single endpoint triggers all 8 patterns in sequence.
     * POST body: { "fromAccount": "ACC001", "toAccount": "ACC002", "amount": 500.00 }
     */
    @PostMapping
    public ResponseEntity<Map<String, Object>> createTransfer(@RequestBody TransferRequest request) {
        TransferCommand command = new TransferCommand(request.fromAccount(), request.toAccount(), request.amount());
        TransferCommandHandler.TransferResult result = commandHandler.handle(command);
        return ResponseEntity.ok(Map.of(
                "transferId", result.transferId().toString(),
                "status", result.status()
        ));
    }

    /**
     * CQRS QUERY: Reads from the read model only. May be eventually consistent.
     */
    @GetMapping("/{id}")
    public ResponseEntity<TransferView> getTransfer(@PathVariable UUID id) {
        return queryHandler.findById(id)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    public record TransferRequest(String fromAccount, String toAccount, BigDecimal amount) {}
}
```

- [ ] **Step 2: Create AdminController.java**

```java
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
```

- [ ] **Step 3: Compile**

```bash
mvn clean compile -q
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 4: Commit**

```bash
git add src/main/java/com/system/design/systemdesign/api/
git commit -m "feat: add TransferController and AdminController REST endpoints"
```

---

## Task 14: Disable Spring Boot Context Test + Full Build Verification

The existing `SystemDesignApplicationTests` uses `@SpringBootTest` which requires all infrastructure running. Mark it to document this requirement.

**Files:**
- Modify: `src/test/java/com/system/design/systemdesign/SystemDesignApplicationTests.java`

- [ ] **Step 1: Update SystemDesignApplicationTests.java**

```java
package com.system.design.systemdesign;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
@Disabled("Requires docker-compose up -d (PostgreSQL + Kafka + Redis) before running")
class SystemDesignApplicationTests {

    @Test
    void contextLoads() {
    }
}
```

- [ ] **Step 2: Run all unit tests**

```bash
mvn test -q 2>&1 | tail -10
```

Expected output (all unit tests pass, @SpringBootTest is skipped):
```
Tests run: 12, Failures: 0, Errors: 0, Skipped: 1
```

- [ ] **Step 3: Commit**

```bash
git add src/test/java/com/system/design/systemdesign/SystemDesignApplicationTests.java
git commit -m "test: disable @SpringBootTest context test until infrastructure is running"
```

---

## Task 15: Manual Demo Run

This is the payoff — run the app and observe all 8 patterns firing in the logs.

- [ ] **Step 1: Verify infrastructure is running**

```bash
docker-compose ps
```

Expected: postgres, zookeeper, kafka, redis all `Up`.

- [ ] **Step 2: Start the application**

```bash
mvn spring-boot:run
```

Wait for: `Started SystemDesignApplication in X seconds`

- [ ] **Step 3: Send a transfer (happy path — observe all 8 patterns in logs)**

```bash
curl -s -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":500.00}' | jq .
```

Expected response:
```json
{ "transferId": "<uuid>", "status": "INITIATED" }
```

Expected log sequence:
```
[API-GATEWAY]   → POST /api/transfers | X-Client-ID: mobile-app-v1
[HASHING]       Stored idempotency key: idempotency:<sha256> → <uuid>
[CQRS]          Transfer saved to write DB. Id: <uuid>
[CQRS]          Transfer view initialized in read DB. Id: <uuid>
[EVENT-DRIVEN]  Publishing to transfer.initiated — transferId: <uuid>
[API-GATEWAY]   ← POST /api/transfers | Response status: 200
[EVENT-DRIVEN]  Received TransferInitiatedEvent for: <uuid>
[CIRCUIT-BREAKER][RETRY] Calling FraudService for transferId: <uuid>
[FRAUD]         Transfer from ACC001 to ACC002 — APPROVED
[EVENT-DRIVEN]  Publishing to transfer.fraud.checked — result: APPROVED
[CQRS]          Updating read model for transfer: <uuid> — fraud result: APPROVED
[BULKHEAD]      Sending notification for transfer: <uuid> — result: APPROVED
[NOTIFICATION]  Sent notification for transfer <uuid> — result: APPROVED
```

- [ ] **Step 4: Test idempotency (Hashing pattern)**

Send the exact same request again:
```bash
curl -s -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":500.00}' | jq .
```

Expected response:
```json
{ "transferId": "<same-uuid>", "status": "DUPLICATE" }
```

- [ ] **Step 5: Query the read model (CQRS query side)**

```bash
curl -s http://localhost:8080/api/transfers/<uuid-from-step-3> \
  -H "X-Client-ID: mobile-app-v1" | jq .
```

Expected:
```json
{
  "id": "<uuid>",
  "fromAccount": "ACC001",
  "toAccount": "ACC002",
  "amount": 500.00,
  "status": "APPROVED",
  "fraudResult": "APPROVED",
  "updatedAt": "2026-..."
}
```

- [ ] **Step 6: Test Circuit Breaker**

Enable failures, send 5 transfers to open the circuit:
```bash
# Enable fraud service failures
curl -s -X POST http://localhost:8080/admin/toggle-fraud-failure | jq .message

# Send 5 transfers (each retries 3x internally, counting toward CB threshold)
for i in {1..5}; do
  curl -s -X POST http://localhost:8080/api/transfers \
    -H "Content-Type: application/json" \
    -H "X-Client-ID: test" \
    -d "{\"fromAccount\":\"CB$i\",\"toAccount\":\"ACC002\",\"amount\":$((i*100)).00}" | jq .status
done

# Check circuit breaker state
curl -s http://localhost:8080/admin/circuit-breaker-state | jq .
```

Expected: `"state": "OPEN"` and transfers returning `status: INITIATED` (but fraud result will be `PENDING_MANUAL_REVIEW` in the read model).

- [ ] **Step 7: Test API Gateway header validation**

```bash
curl -s -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":50.00}'
```

Expected: `400 Bad Request` with message `Missing required header: X-Client-ID`.

- [ ] **Step 8: Test Bulkhead**

```bash
curl -s -X POST http://localhost:8080/admin/toggle-notif-failure | jq .message
```

Send a new transfer and observe the Bulkhead fallback log:
```
[BULKHEAD] Notification dropped — pool saturated or failed for transfer: <uuid>
```

Transfer still completes successfully — core processing is unaffected.

---

## Pattern Interview Reference

| Pattern | One-line definition | Where in this code | "What breaks without it?" |
|---------|--------------------|--------------------|--------------------------|
| **System Design** | Architecture of scalable distributed systems | The whole app | N/A |
| **API Gateway** | Single entry point for cross-cutting concerns | `GatewayFilter.java` | Every client needs to know every service's URL; no central auth |
| **Hashing** | Deterministic fixed-size fingerprint of data | `IdempotencyService.java` | Duplicate transfers get processed multiple times |
| **CQRS** | Separate read and write models | `command/` + `query/` packages | Write and read share a model — can't optimize independently |
| **Event-Driven** | Components communicate via async events | Kafka topics, `*Consumer.java` | Fraud check and notification block the transfer response |
| **Circuit Breaker** | Fail fast when a dependency is down | `FraudCallWrapper.java` | Slow/failing fraud service hangs all transfer threads |
| **Retry** | Re-attempt on transient failure with backoff | `FraudCallWrapper.java` | Transient failures never succeed — false positives in fraud rejection |
| **Bulkhead** | Isolate thread pools to contain failures | `NotificationDispatcher.java` | Notification failures exhaust the shared thread pool, killing transfers |
