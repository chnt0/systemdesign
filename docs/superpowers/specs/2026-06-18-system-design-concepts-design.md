# System Design Concepts — Banking Transfer App

**Date:** 2026-06-18  
**Goal:** Interview preparation — understand and demonstrate 8 system design patterns through a runnable banking transfer application.

---

## Overview

A single Spring Boot application backed by real infrastructure (PostgreSQL, Kafka, Redis) via Docker Compose. The domain is a **bank-to-bank money transfer system**. Every request to transfer money triggers all 8 patterns in sequence, making the relationships between patterns visible and explainable.

### Patterns Covered

| # | Pattern | Role in This App |
|---|---------|-----------------|
| 1 | System Design | The overall architecture itself |
| 2 | API Gateway | Single entry point filter — logs, validates `X-Client-ID` header |
| 3 | Hashing | SHA-256 idempotency key stored in Redis to prevent duplicate transfers |
| 4 | CQRS | Separate PostgreSQL schemas for write (commands) and read (queries) |
| 5 | Event Driven | Kafka topics connect transfer initiation → fraud check → notification |
| 6 | Circuit Breaker | Resilience4j wrapping Fraud Service — CLOSED/OPEN/HALF_OPEN states |
| 7 | Retry | Resilience4j Retry on Fraud Service — 3 attempts, exponential backoff |
| 8 | Bulkhead | Resilience4j ThreadPoolBulkhead isolating Notification Service thread pool |

---

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                  Docker Compose                          │
│  ┌──────────────┐  ┌───────────────┐  ┌──────────────┐  │
│  │  PostgreSQL  │  │  Kafka +      │  │    Redis     │  │
│  │  write_schema│  │  Zookeeper    │  │ (idempotency)│  │
│  │  read_schema │  │               │  │              │  │
│  └──────────────┘  └───────────────┘  └──────────────┘  │
└──────────────────────────────────────────────────────────┘
                           │
              ┌────────────▼────────────┐
              │   Spring Boot App       │
              │  [GatewayFilter]        │
              │  [TransferController]   │
              │  [IdempotencyService]   │
              │  [TransferCommandHandler] → write DB
              │  [Kafka Producer]       │ → transfer.initiated
              │  [FraudCheckConsumer]   │ ← transfer.initiated
              │    CircuitBreaker+Retry │
              │    [FraudService]       │ (toggleable failure)
              │  [Kafka Producer]       │ → transfer.fraud.checked
              │  [ReadModelUpdater]     │ ← transfer.fraud.checked → read DB
              │  [NotificationConsumer] │ ← transfer.fraud.checked
              │    Bulkhead             │
              │    [NotificationService]│ (toggleable failure)
              │  [TransferQueryHandler] │ ← read DB
              └─────────────────────────┘
```

---

## Package Structure

```
com.system.design.systemdesign
├── gateway/
│   └── GatewayFilter.java
├── transfer/
│   ├── command/
│   │   ├── TransferCommand.java          # record
│   │   ├── Transfer.java                 # JPA entity (write schema)
│   │   ├── TransferRepository.java
│   │   └── TransferCommandHandler.java
│   └── query/
│       ├── TransferView.java             # JPA entity (read schema)
│       ├── TransferViewRepository.java
│       └── TransferQueryHandler.java
├── fraud/
│   └── FraudService.java                 # AtomicBoolean failureEnabled
├── notification/
│   └── NotificationService.java          # AtomicBoolean failureEnabled
├── events/
│   ├── TransferInitiatedEvent.java       # record
│   ├── FraudCheckedEvent.java            # record
│   ├── TransferEventProducer.java
│   ├── FraudCheckConsumer.java
│   ├── ReadModelUpdaterConsumer.java
│   └── NotificationConsumer.java
├── hashing/
│   └── IdempotencyService.java
├── resilience/
│   └── ResilienceConfig.java
├── admin/
│   └── AdminController.java
└── config/
    ├── KafkaConfig.java
    └── DataSourceConfig.java
```

---

## Data Models

### PostgreSQL — Write Schema (`write_schema.transfers`)

```sql
CREATE TABLE write_schema.transfers (
  id           UUID PRIMARY KEY,
  from_account VARCHAR(20)    NOT NULL,
  to_account   VARCHAR(20)    NOT NULL,
  amount       DECIMAL(15,2)  NOT NULL,
  status       VARCHAR(20)    NOT NULL,  -- INITIATED, APPROVED, REJECTED, PENDING_MANUAL_REVIEW
  created_at   TIMESTAMP      NOT NULL DEFAULT NOW()
);
```

### PostgreSQL — Read Schema (`read_schema.transfer_views`)

```sql
CREATE TABLE read_schema.transfer_views (
  id           UUID PRIMARY KEY,
  from_account VARCHAR(20),
  to_account   VARCHAR(20),
  amount       DECIMAL(15,2),
  status       VARCHAR(20),
  fraud_result VARCHAR(20),   -- APPROVED, REJECTED, PENDING_MANUAL_REVIEW
  updated_at   TIMESTAMP
);
```

### Redis

- **Key:** `idempotency:<sha256(fromAccount:toAccount:amount)>`
- **Value:** transfer UUID (string)
- **TTL:** 24 hours

### Kafka Topics

| Topic | Producer | Consumers |
|-------|----------|-----------|
| `transfer.initiated` | TransferEventProducer | FraudCheckConsumer |
| `transfer.fraud.checked` | TransferEventProducer | ReadModelUpdaterConsumer, NotificationConsumer |

---

## Pattern Definitions & Implementation Details

### 1. System Design
The practice of defining the architecture, components, and data flow of a scalable system. This entire application is the system design demonstration — showing how independent concerns (write path, read path, fraud, notification) are separated and connected through well-defined interfaces (Kafka topics, REST endpoints).

### 2. API Gateway
**Definition:** A single entry point that handles cross-cutting concerns (authentication, logging, routing, rate limiting) before requests reach backend services.

**Implementation:** `GatewayFilter extends OncePerRequestFilter`
- Logs every incoming request: method, URI, `X-Client-ID` header
- Returns `400 Bad Request` if `X-Client-ID` header is absent
- Logs response status on completion

### 3. Hashing
**Definition:** A function that maps data of arbitrary size to a fixed-size value. Used here for idempotency — generating a deterministic key from transfer fields so duplicate requests are detected.

**Implementation:** `IdempotencyService`
- Computes `SHA-256(fromAccount + ":" + toAccount + ":" + amount)`
- Checks Redis: if key exists → return cached transfer ID (no duplicate processing)
- If key absent → store key in Redis with 24h TTL, proceed with transfer

### 4. CQRS (Command Query Responsibility Segregation)
**Definition:** Separates read and write operations into distinct models. Writes go through commands that mutate state; reads go through queries that never mutate state. Enables independent scaling and optimization of each side.

**Implementation:**
- `TransferCommandHandler` → writes to `write_schema.transfers` via `TransferRepository`
- `ReadModelUpdaterConsumer` listens to Kafka, updates `read_schema.transfer_views`
- `TransferQueryHandler` → reads from `read_schema.transfer_views` via `TransferViewRepository`
- Two separate `DataSource` beans configured in `DataSourceConfig`

### 5. Event-Driven Architecture
**Definition:** Components communicate by producing and consuming events asynchronously. Producers do not know about consumers. Enables loose coupling and independent scaling.

**Implementation:**
- `TransferEventProducer` publishes `TransferInitiatedEvent` to Kafka after write DB save
- `FraudCheckConsumer` reacts to `transfer.initiated`, performs fraud check, publishes `FraudCheckedEvent`
- `ReadModelUpdaterConsumer` and `NotificationConsumer` react to `transfer.fraud.checked` independently

### 6. Circuit Breaker
**Definition:** A stateful proxy that monitors calls to a dependency. After a threshold of failures it "opens" the circuit (fast-fails without calling the dependency) to prevent cascading failures. After a wait period it moves to HALF_OPEN to test recovery.

**States:** `CLOSED` (normal) → `OPEN` (failing fast) → `HALF_OPEN` (testing) → `CLOSED`

**Implementation:** Resilience4j `@CircuitBreaker(name = "fraud")` on `FraudService.check()`
- `slidingWindowSize=5` — evaluates last 5 calls
- `waitDurationInOpenState=10s` — stays OPEN for 10 seconds
- `permittedNumberOfCallsInHalfOpenState=1`
- Fallback: marks transfer as `PENDING_MANUAL_REVIEW`

### 7. Retry Mechanism
**Definition:** Automatically re-attempts a failed operation a configured number of times before giving up. Combined with exponential backoff to avoid thundering herd problems.

**Implementation:** Resilience4j `@Retry(name = "fraud")` on `FraudService.check()`
- `maxAttempts=3`
- `waitDuration=500ms` with `enableExponentialBackoff=true` (500ms → 1s → 2s)
- Retry executes inside the Circuit Breaker — failed retries count toward CB failure threshold

### 8. Bulkhead
**Definition:** Isolates resources (thread pools, connection pools) so that a failure in one part of the system does not exhaust resources needed by another. Named after the compartments in a ship's hull.

**Implementation:** Resilience4j `@Bulkhead(name = "notification", type = THREADPOOL)` on `NotificationService.send()`
- Dedicated thread pool: `maxThreadPoolSize=2`, `queueCapacity=5`
- If notification pool is saturated or notification fails: transfer completes normally, notification is dropped with a warning log
- Core banking processing thread pool is never touched by notification failures

---

## REST API

```
POST /api/transfers
  Headers: X-Client-ID: <client-id>
  Body: { "fromAccount": "ACC001", "toAccount": "ACC002", "amount": 500.00 }
  Response 200: { "transferId": "<uuid>", "status": "INITIATED" }
  Response 200 (duplicate): { "transferId": "<uuid>", "status": "DUPLICATE" }
  Response 400: missing X-Client-ID header

GET /api/transfers/{id}
  Response 200: { "id", "fromAccount", "toAccount", "amount", "status", "fraudResult", "updatedAt" }

POST /admin/toggle-fraud-failure     # toggle FraudService to start throwing exceptions
POST /admin/toggle-notif-failure     # toggle NotificationService to start throwing exceptions
GET  /admin/circuit-breaker-state    # returns current CB state (CLOSED/OPEN/HALF_OPEN)
```

---

## Infrastructure

### Docker Compose

Services: `postgres:16`, `confluentinc/cp-zookeeper:7.6.0`, `confluentinc/cp-kafka:7.6.0`, `redis:7`

PostgreSQL database: `bankingdb`, user: `banking`, password: `banking`

Schemas created at startup via `init.sql` mounted into the container.

### Running the Project

```bash
docker-compose up -d
mvn spring-boot:run

# Demo circuit breaker:
POST /admin/toggle-fraud-failure     # enable failures
POST /api/transfers (x5)             # open the circuit
GET  /admin/circuit-breaker-state    # → OPEN
# wait 10s
POST /api/transfers                  # → HALF_OPEN test call
```

---

## Dependencies (pom.xml additions)

```xml
spring-boot-starter-web
spring-boot-starter-data-jpa
spring-kafka
spring-boot-starter-data-redis
resilience4j-spring-boot3
spring-boot-starter-aop
org.postgresql:postgresql
```

---

## Interview Talking Points

For each pattern, be ready to answer:
1. **What problem does it solve?**
2. **What are the trade-offs?**
3. **Where in this codebase can I show you the code?**
4. **What happens if you remove it?** (e.g., without bulkhead: notification failures block transfer threads)
