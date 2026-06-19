# System Design Patterns — Banking Demo

Spring Boot 4.1.0 app that demonstrates 8 system design patterns in a real banking/money transfer domain. Every pattern is visible in the logs when you run the demo commands below.

---

## How to Run

**Prerequisites:** Docker Desktop, Java 17, Maven

```bash
# 1. Start infrastructure
docker compose up -d

# 2. Start the app
mvn spring-boot:run
```

> PostgreSQL is on port **5433** (not 5432) because a local Postgres instance owns 5432.

---

## Patterns

### 1. API Gateway

**Definition**  
A single entry point for all client requests. The gateway handles cross-cutting concerns — authentication, logging, rate limiting, routing — without touching business logic. Clients never talk directly to backend services.

**In this project**  
`GatewayFilter.java` is a servlet filter (`OncePerRequestFilter`) that runs before every request:
- Logs every incoming request and outgoing response
- Requires an `X-Client-ID` header on all `/api/**` calls
- `/admin/**` routes bypass authentication (internal tooling)

**Demo**

```bash
# REJECTED — missing header
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":100}'
# → HTTP 400: Missing required header: X-Client-ID

# ACCEPTED — header present
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":100}'
# → {"transferId":"...","status":"INITIATED"}

# Admin endpoint — no header needed
curl -X GET http://localhost:8080/admin/circuit-breaker-state
```

**What you see in the logs**
```
[API-GATEWAY] → POST /api/transfers | X-Client-ID: mobile-app-v1
[API-GATEWAY] ← POST /api/transfers | Response status: 200
```

---

### 2. CQRS (Command Query Responsibility Segregation)

**Definition**  
Separate the write path (commands that change state) from the read path (queries that return state). They use different models, different storage schemas, and never share code. The read model is updated asynchronously via events — it is **eventually consistent**.

**In this project**

| Side | Class | Database |
|------|-------|----------|
| Write | `TransferCommandHandler` + `Transfer` entity | `write_schema.transfers` |
| Read | `TransferQueryHandler` + `TransferView` entity | `read_schema.transfer_views` |

`POST /api/transfers` → writes to `write_schema` only.  
`GET /api/transfers/{id}` → reads from `read_schema` only.  
The read model is updated only when a `FraudCheckedEvent` arrives from Kafka.

**Demo**

```bash
# Write — command
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":500}'
# → {"transferId":"<ID>","status":"INITIATED"}

# Query immediately — read model shows INITIATED (not yet updated)
curl http://localhost:8080/api/transfers/<ID> -H "X-Client-ID: mobile-app-v1"
# → {"status":"INITIATED","fraudResult":null}

# Wait ~2 seconds for Kafka event to propagate
sleep 2
curl http://localhost:8080/api/transfers/<ID> -H "X-Client-ID: mobile-app-v1"
# → {"status":"APPROVED","fraudResult":"APPROVED"}
```

**What you see in the logs**
```
[CQRS] Transfer saved to write DB. Id: <ID>
[CQRS] Transfer view initialized in read DB. Id: <ID>
[CQRS] Updating read model for transfer: <ID> — fraud result: APPROVED
[CQRS] Read model updated. TransferId: <ID>, status: APPROVED
```

> **Interview talking point:** "If you call GET immediately after POST, you might see status=INITIATED even though fraud already completed. That gap is the definition of eventual consistency."

---

### 3. Event-Driven Architecture

**Definition**  
Components communicate by publishing and consuming events through a message broker (Kafka). The producer has no knowledge of who consumes the event. This decouples services so each can scale, fail, and be deployed independently.

**In this project**

```
POST /api/transfers
    ↓
TransferCommandHandler publishes → [transfer.initiated] topic
    ↓
FraudCheckConsumer consumes → runs fraud check → publishes → [transfer.fraud.checked] topic
    ↓
ReadModelUpdaterConsumer (group: read-model-group)  ← both consume independently
NotificationConsumer    (group: notification-group) ←
```

Two consumers on the same `transfer.fraud.checked` topic with **different consumer groups** — each receives every message.

**Demo**

```bash
# Send a transfer and watch the logs in real time
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":200}'
```

**What you see in the logs**
```
[EVENT-DRIVEN] Publishing to transfer.initiated — transferId: <ID>
[EVENT-DRIVEN] Received TransferInitiatedEvent for: <ID>
[EVENT-DRIVEN] Publishing to transfer.fraud.checked — transferId: <ID>, result: APPROVED
[EVENT-DRIVEN] Received FraudCheckedEvent for notification: <ID>
```

---

### 4. Hashing (Idempotency via SHA-256)

**Definition**  
Hashing converts variable-length input into a fixed-size key. Used here for **idempotency**: if the same transfer parameters are submitted twice, the system detects the duplicate and returns the original result instead of creating a second transfer.

**In this project**  
`IdempotencyService.java` hashes `fromAccount:toAccount:amount` using SHA-256, stores the result in Redis with a 24-hour TTL. On every request, it checks Redis first.

```
SHA-256("ACC001:ACC002:500.00") → "e64148a2..."
Redis key: idempotency:e64148a2...  →  value: <transferId>
```

**Demo**

```bash
# First request — creates transfer
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":500}'
# → {"transferId":"abc-123","status":"INITIATED"}

# Same request again — duplicate detected
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":500}'
# → {"transferId":"abc-123","status":"DUPLICATE"}
```

**What you see in the logs**
```
[HASHING] Stored idempotency key: idempotency:e64148a2... → abc-123
[HASHING] Duplicate transfer detected. Key: idempotency:e64148a2... → TransferId: abc-123
```

> **Interview talking point:** "SHA-256 is deterministic — same input always produces the same output. This lets us detect duplicates without storing a list of all historical requests. The 24h TTL bounds Redis memory growth."

---

### 5. Circuit Breaker

**Definition**  
Prevents cascading failures by stopping calls to a failing service. Has three states:
- **CLOSED** — normal, calls pass through
- **OPEN** — service is failing, calls fast-fail to a fallback for a cooldown period
- **HALF_OPEN** — after cooldown, allows one test call; success → CLOSED, failure → OPEN again

**In this project**  
`FraudCallWrapper.java` wraps `FraudService` with Resilience4j's `@CircuitBreaker`.

Config (application.properties):
- Opens after **5 consecutive failures**
- Stays OPEN for **10 seconds**
- HALF_OPEN allows **1 test call**

Fallback returns `PENDING_MANUAL_REVIEW` so the transfer is not lost.

**Demo**

```bash
# Step 1: Enable fraud service failures
curl -X POST http://localhost:8080/admin/toggle-fraud-failure
# → {"fraudFailureEnabled":true}

# Step 2: Send 5 transfers (each retries 3x internally, then counts as failure)
for i in 1 2 3 4 5; do
  curl -s -X POST http://localhost:8080/api/transfers \
    -H "Content-Type: application/json" \
    -H "X-Client-ID: mobile-app-v1" \
    -d "{\"fromAccount\":\"TEST$i\",\"toAccount\":\"ACC002\",\"amount\":$((i*10))}"
done

# Step 3: Check state — circuit is now OPEN
curl http://localhost:8080/admin/circuit-breaker-state
# → {"state":"OPEN","failureRate":100.0,"explanation":"Circuit open — calls fast-fail to fallback"}

# Step 4: Fix fraud service
curl -X POST http://localhost:8080/admin/toggle-fraud-failure

# Step 5: Wait 10 seconds for cooldown
sleep 10

# Step 6: One test call — circuit moves to HALF_OPEN, success closes it
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"RECOVERY","toAccount":"ACC002","amount":1}'

# Step 7: Circuit is CLOSED again
curl http://localhost:8080/admin/circuit-breaker-state
# → {"state":"CLOSED","explanation":"Normal — all calls pass through"}
```

**What you see in the logs**
```
[CIRCUIT-BREAKER][RETRY] Calling FraudService for transferId: <ID>
[CIRCUIT-BREAKER] Circuit OPEN — fallback activated for transferId: <ID>
```

---

### 6. Retry Mechanism

**Definition**  
Automatically retries a failed operation a configurable number of times with delays between attempts. Uses **exponential backoff** to avoid hammering a recovering service.

**In this project**  
`FraudCallWrapper.java` stacks `@Retry` inside `@CircuitBreaker`:

```
CircuitBreaker (outer) → Retry (inner) → FraudService.check()
```

Config (application.properties):
- **3 attempts** total
- Delays: **500ms → 1000ms → 2000ms** (doubles each time)

**Demo**

```bash
# Enable failures so retries kick in
curl -X POST http://localhost:8080/admin/toggle-fraud-failure

# Send one transfer — watch the logs to see 3 attempts
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"RETRY_TEST","toAccount":"ACC002","amount":50}'
```

**What you see in the logs** (3 attempts, ~3.5s total delay)
```
[CIRCUIT-BREAKER][RETRY] Calling FraudService for transferId: <ID>   ← attempt 1, fails
[CIRCUIT-BREAKER][RETRY] Calling FraudService for transferId: <ID>   ← attempt 2 (500ms later), fails
[CIRCUIT-BREAKER][RETRY] Calling FraudService for transferId: <ID>   ← attempt 3 (1s later), fails
[CIRCUIT-BREAKER] Circuit OPEN — fallback activated                   ← after 5 failures total
```

> **Interview talking point:** "Retry and Circuit Breaker are complements. Retry handles transient errors (network blip, momentary overload). Circuit Breaker handles sustained failures — once the threshold is hit, it stops retrying entirely to let the downstream service recover."

---

### 7. Bulkhead

**Definition**  
Isolates resources so a failure in one part of the system cannot exhaust resources shared with other parts. Named after the watertight compartments in a ship hull — one flooded compartment doesn't sink the ship.

**In this project**  
`NotificationDispatcher.java` uses Resilience4j's `@Bulkhead(type = THREADPOOL)`. Notification runs in its own dedicated thread pool, completely separate from the main request-handling threads.

Config (application.properties):
- Max threads: **2**
- Queue capacity: **5**
- If pool is full: `BulkheadFullException` → fallback logs a warning, transfer continues normally

**Demo**

```bash
# Enable notification failures to trigger fallback
curl -X POST http://localhost:8080/admin/toggle-notif-failure
# → {"notifFailureEnabled":true}

# Send a transfer — notification fails but transfer succeeds
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"BULK_TEST","toAccount":"ACC002","amount":75}'

# Restore notification service
curl -X POST http://localhost:8080/admin/toggle-notif-failure
```

**What you see in the logs**
```
# Normal case — notification runs in isolated pool thread (onPool-worker-*)
[BULKHEAD] Sending notification for transfer: <ID> — result: APPROVED
[NOTIFICATION] Sent notification for transfer <ID> — result: APPROVED

# Failure case — fallback fires, transfer unaffected
[BULKHEAD] Notification dropped — pool saturated or failed for transfer: <ID>
```

> **Interview talking point:** "Without the bulkhead, a slow notification service would block threads shared with transfer processing — eventually bringing down the whole app. The bulkhead caps the blast radius: notification problems stay in the notification pool."

---

### 8. System Design (Putting It All Together)

**Definition**  
System design is the practice of decomposing a complex problem into components that each have a clear responsibility, communicate through well-defined interfaces, and can fail independently.

**In this project — one transfer triggers all 7 other patterns in sequence:**

```
Client → [API Gateway] validates X-Client-ID header
       → [Hashing] checks Redis for duplicate (SHA-256 key)
       → [CQRS Write] saves Transfer to write_schema
       → [CQRS Read] initializes TransferView in read_schema
       → [Hashing] stores idempotency key in Redis (24h TTL)
       → [Event-Driven] publishes TransferInitiatedEvent to Kafka

Kafka  → [Event-Driven] FraudCheckConsumer receives event
       → [Circuit Breaker + Retry] calls FraudService with resilience
       → [Event-Driven] publishes FraudCheckedEvent to Kafka

Kafka  → [CQRS] ReadModelUpdaterConsumer updates read_schema (eventual consistency)
       → [Event-Driven] NotificationConsumer receives event
       → [Bulkhead] NotificationDispatcher sends in isolated thread pool
```

**Full demo — single command, all patterns visible**

```bash
# Send one transfer
curl -X POST http://localhost:8080/api/transfers \
  -H "Content-Type: application/json" \
  -H "X-Client-ID: mobile-app-v1" \
  -d '{"fromAccount":"ACC001","toAccount":"ACC002","amount":999}'
```

In the logs you will see all 8 pattern tags fire in sequence:
```
[API-GATEWAY]           → POST /api/transfers
[HASHING]               Stored idempotency key: idempotency:...
[CQRS]                  Transfer saved to write DB
[CQRS]                  Transfer view initialized in read DB
[EVENT-DRIVEN]          Publishing to transfer.initiated
[API-GATEWAY]           ← POST /api/transfers | Response status: 200
[EVENT-DRIVEN]          Received TransferInitiatedEvent
[CIRCUIT-BREAKER][RETRY] Calling FraudService
[EVENT-DRIVEN]          Publishing to transfer.fraud.checked, result: APPROVED
[CQRS]                  Updating read model — fraud result: APPROVED
[BULKHEAD]              Sending notification in isolated thread pool
[NOTIFICATION]          Sent notification — result: APPROVED
[CQRS]                  Read model updated, status: APPROVED
[API-GATEWAY]           ← GET /api/transfers/<ID> | Response status: 200
```

---

## Project Structure

```
src/main/java/com/system/design/systemdesign/
├── api/
│   ├── TransferController.java      # POST /api/transfers, GET /api/transfers/{id}
│   └── AdminController.java         # /admin/* demo controls
├── gateway/
│   └── GatewayFilter.java           # API Gateway pattern
├── transfer/
│   ├── command/                     # CQRS write side
│   │   ├── TransferCommand.java
│   │   ├── Transfer.java            # write_schema.transfers entity
│   │   ├── TransferRepository.java
│   │   └── TransferCommandHandler.java
│   └── query/                       # CQRS read side
│       ├── TransferView.java        # read_schema.transfer_views entity
│       ├── TransferViewRepository.java
│       └── TransferQueryHandler.java
├── events/
│   ├── TransferInitiatedEvent.java  # Kafka event record
│   ├── FraudCheckedEvent.java       # Kafka event record
│   ├── TransferEventProducer.java   # Event-Driven: publishes events
│   ├── FraudCallWrapper.java        # Circuit Breaker + Retry (separate bean for AOP)
│   ├── FraudCheckConsumer.java      # Consumes transfer.initiated
│   ├── ReadModelUpdaterConsumer.java # Consumes transfer.fraud.checked → updates read model
│   └── NotificationConsumer.java   # Consumes transfer.fraud.checked → sends notification
├── fraud/
│   └── FraudService.java            # Toggleable failure bean for demos
├── notification/
│   ├── NotificationService.java     # Toggleable failure bean for demos
│   └── NotificationDispatcher.java  # Bulkhead pattern (ThreadPool)
├── hashing/
│   └── IdempotencyService.java      # SHA-256 + Redis idempotency
└── config/
    └── KafkaConfig.java             # Producer, consumer, topic, container factory beans
```

---

## Admin Endpoints (no X-Client-ID required)

| Endpoint | Description |
|---|---|
| `POST /admin/toggle-fraud-failure` | Enable/disable FraudService exceptions |
| `POST /admin/toggle-notif-failure` | Enable/disable NotificationService exceptions |
| `GET /admin/circuit-breaker-state` | Show CLOSED / OPEN / HALF_OPEN + metrics |
