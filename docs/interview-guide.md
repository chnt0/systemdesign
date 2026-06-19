# System Design Interview Guide

Quick reference for the 8 most asked patterns in backend interviews.
Each section has: definition, when to use it, how it works, tradeoffs, and code.

---

## 1. System Design (general)

### What it is
The process of breaking a complex problem into components that each have **one clear responsibility**, communicate through **well-defined interfaces**, and can **fail independently**.

### Core questions interviewers ask
- "How would you design Twitter / Uber / a payment system?"
- "How does your system scale?"
- "What happens when X service goes down?"

### Framework to answer any design question

```
1. Clarify requirements
   - Scale: 1k users or 1M? Read-heavy or write-heavy?
   - Availability vs consistency (CAP theorem)
   - Latency requirements

2. Estimate load
   - Requests per second, storage, bandwidth

3. Define the API
   - What endpoints exist? What do they return?

4. Design the data model
   - What tables/collections? What are the relationships?

5. High-level design
   - Draw the boxes: clients → gateway → services → DB → cache

6. Deep dive on bottlenecks
   - Where does it fail? How do you scale the slowest part?
```

### Key concepts to know

| Concept | One line |
|---|---|
| Horizontal scaling | Add more machines |
| Vertical scaling | Add more resources to one machine |
| Load balancer | Distributes traffic across instances |
| CDN | Caches static assets close to users |
| Database sharding | Split data across multiple DBs by key |
| Read replica | Copy of DB for read-only queries |
| Cache | Store expensive results in fast memory (Redis) |
| Message queue | Async buffer between services (Kafka, RabbitMQ) |
| CAP theorem | A distributed system can only guarantee 2 of: Consistency, Availability, Partition tolerance |

---

## 2. API Gateway

### What it is
A **single entry point** for all client requests. The gateway handles cross-cutting concerns so backend services don't have to.

### Responsibilities
- **Authentication / Authorization** — validate tokens before requests reach services
- **Rate limiting** — block clients that send too many requests
- **Routing** — forward `/users/**` to the user service, `/orders/**` to order service
- **SSL termination** — decrypt HTTPS once at the gateway
- **Request logging** — one place to audit all traffic

### When to use it
Any time you have more than one backend service. Without a gateway, every client must know the address of every service — and every service must implement auth, logging, and rate limiting itself.

### The alternative (and why it's bad)
Without a gateway, clients talk directly to services. If you need to add auth to 10 services, you change 10 services. With a gateway, you change one.

### Tradeoffs
| Pro | Con |
|---|---|
| Single place to add cross-cutting logic | Single point of failure (mitigate with redundancy) |
| Decouples clients from backend topology | Extra network hop adds latency |
| Easy to version APIs | Can become a bottleneck |

### Implementation in this project
```java
// GatewayFilter.java — runs before every request
@Component
public class GatewayFilter extends OncePerRequestFilter {
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain chain) throws ... {
        String clientId = request.getHeader("X-Client-ID");

        if (uri.startsWith("/admin")) {          // admin bypasses auth
            chain.doFilter(request, response);
            return;
        }

        if (clientId == null || clientId.isBlank()) {
            response.sendError(400, "Missing X-Client-ID");
            return;                              // request stops here
        }

        chain.doFilter(request, response);       // passes through
    }
}
```

### Interview one-liner
> "The API Gateway is the front door of your system. Everything goes through it, so you only solve auth, logging, and rate limiting once."

---

## 3. CQRS — Command Query Responsibility Segregation

### What it is
Split your system into two paths:
- **Command** — writes that change state (`POST`, `PUT`, `DELETE`)
- **Query** — reads that return state (`GET`)

Each path has its own model, its own classes, and often its own database schema.

### Why separate them?
Reads and writes have different needs:
- Reads need to be **fast and denormalized** — join tables in advance, return flat JSON
- Writes need to be **consistent and validated** — normalize data, enforce business rules

If you use one model for both, it becomes a compromise that's mediocre at both.

### Eventual consistency
The read model is updated **asynchronously** (via events or a background job). There is a window of time where a GET returns stale data after a write. This is the main tradeoff of CQRS.

```
POST /transfers → writes to write_schema.transfers
                → publishes event to Kafka
                   ↓
              (async, ~100ms later)
              Kafka consumer updates read_schema.transfer_views
                   ↓
GET /transfers/{id} → reads from read_schema.transfer_views
```

### When to use it
- High read:write ratio (social feed, product catalog)
- Read and write models have very different shapes
- You need to scale reads independently of writes

### When NOT to use it
- Simple CRUD apps — the complexity is not worth it
- Strong consistency required — if you can't tolerate stale reads

### Implementation in this project
```java
// WRITE side — command handler touches only write_schema
@Service
public class TransferCommandHandler {
    private final TransferRepository transferRepository; // write_schema.transfers

    @Transactional
    public TransferResult handle(TransferCommand command) {
        Transfer transfer = new Transfer(UUID.randomUUID(), ...);
        transferRepository.save(transfer);      // write DB
        eventProducer.publishTransferInitiated(...); // async update to read model
        return new TransferResult(transfer.getId(), "INITIATED");
    }
}

// READ side — query handler touches only read_schema
@Service
public class TransferQueryHandler {
    private final TransferViewRepository viewRepository; // read_schema.transfer_views

    public Optional<TransferView> findById(UUID id) {
        return viewRepository.findById(id);     // read DB — never touches write DB
    }
}

// READ MODEL UPDATER — runs asynchronously via Kafka
@KafkaListener(topics = "transfer.fraud.checked", groupId = "read-model-group")
public void consume(FraudCheckedEvent event) {
    viewRepository.findById(event.transferId()).ifPresent(view -> {
        view.setStatus(event.result());         // update read model from event
        viewRepository.save(view);
    });
}
```

### Interview one-liner
> "CQRS separates reads from writes so each can be optimized for its specific access pattern. The tradeoff is eventual consistency — the read model may lag behind the write model by the time events propagate."

---

## 4. Event-Driven Architecture

### What it is
Components communicate by **publishing events** to a message broker instead of calling each other directly. The publisher does not know who consumes the event. Consumers do not know who produced it.

### Key concepts

| Term | Meaning |
|---|---|
| Event | Something that happened in the past ("TransferInitiated") |
| Topic | Named channel in the broker where events are published |
| Producer | Publishes events to a topic |
| Consumer | Subscribes to a topic and processes events |
| Consumer group | Multiple instances of the same consumer share the work |

### Why it matters
```
// Tight coupling — bad
transferService.checkFraud();        // what if fraud service is down?
transferService.sendNotification();  // what if notification is slow?
transferService.updateReadModel();   // these failures block the transfer

// Event-driven — better
eventProducer.publish(new TransferInitiatedEvent()); // fire and forget
// fraud check, notification, read model update all happen independently
```

### Tradeoffs
| Pro | Con |
|---|---|
| Services are decoupled — can fail independently | Harder to trace a request end-to-end |
| Each consumer scales independently | Eventual consistency |
| Easy to add new consumers without changing producer | Message ordering guarantees are complex |
| Producer responds fast — doesn't wait for consumers | Debugging requires distributed tracing |

### Implementation in this project
```java
// PRODUCER — publishes without knowing who consumes
@Component
public class TransferEventProducer {
    public void publishTransferInitiated(TransferInitiatedEvent event) {
        kafkaTemplate.send("transfer.initiated", event.transferId().toString(), event);
    }
}

// CONSUMER 1 — fraud check (group: fraud-group)
@KafkaListener(topics = "transfer.initiated", groupId = "fraud-group")
public void consume(TransferInitiatedEvent event) {
    String result = fraudService.check(event.fromAccount(), event.toAccount());
    eventProducer.publishFraudChecked(new FraudCheckedEvent(event.transferId(), result));
}

// CONSUMER 2 — read model update (group: read-model-group)
// CONSUMER 3 — notification (group: notification-group)
// Both consume the SAME topic independently — each gets every message
```

### Interview one-liner
> "Event-driven architecture decouples services by having them communicate through a broker instead of direct calls. The producer publishes an event and is done — consumers react at their own pace and scale independently."

---

## 5. Circuit Breaker

### What it is
A pattern that **stops calls to a failing service** to prevent cascading failures. When downstream failures exceed a threshold, the circuit "opens" and all calls fast-fail to a fallback — giving the failing service time to recover.

### The three states

```
         threshold           cooldown         test call
         exceeded            expires          succeeds
CLOSED ──────────→ OPEN ──────────────→ HALF_OPEN ──→ CLOSED
  ↑                              (fails)         |
  └──────────────────────────────────────────────┘
                            test call fails → back to OPEN
```

| State | Behavior |
|---|---|
| **CLOSED** | Normal — all calls pass through |
| **OPEN** | Failing — all calls immediately return fallback, no actual call made |
| **HALF_OPEN** | Recovery check — one test call allowed through |

### Why it prevents cascading failures
Without circuit breaker: service A calls service B, B is slow, A's threads pile up waiting, A runs out of threads, A goes down too.

With circuit breaker: after 5 failures, A stops calling B immediately and returns a fallback. A stays healthy. B gets breathing room to recover.

### Config in this project
```properties
# Opens after 5 failures (100% failure rate in 5-call window)
resilience4j.circuitbreaker.instances.fraud.sliding-window-size=5
resilience4j.circuitbreaker.instances.fraud.failure-rate-threshold=100

# Stays open for 10 seconds
resilience4j.circuitbreaker.instances.fraud.wait-duration-in-open-state=10s

# HALF_OPEN allows 1 test call
resilience4j.circuitbreaker.instances.fraud.permitted-number-of-calls-in-half-open-state=1
```

### Implementation in this project
```java
// IMPORTANT: must be a SEPARATE bean — Spring AOP only intercepts
// calls that go through the proxy (i.e. from another bean).
// If you call an @CircuitBreaker method on 'this', it bypasses the proxy.
@Component
public class FraudCallWrapper {

    @CircuitBreaker(name = "fraud", fallbackMethod = "fraudFallback")
    @Retry(name = "fraud")
    public String callWithResilience(TransferInitiatedEvent event) {
        return fraudService.check(event.fromAccount(), event.toAccount());
    }

    // Called when circuit is OPEN or all retries exhausted
    public String fraudFallback(TransferInitiatedEvent event, Exception e) {
        return "PENDING_MANUAL_REVIEW";  // don't lose the transfer
    }
}
```

### Interview one-liner
> "The circuit breaker stops calls to a failing service so one slow dependency doesn't take down your whole system. It buys the downstream service time to recover while your service stays healthy by returning a fallback."

---

## 6. Retry Mechanism

### What it is
Automatically **retry a failed operation** before reporting it as an error. Used for **transient failures** — network blips, temporary timeouts, brief overload.

### Backoff strategies

| Strategy | Example | Use case |
|---|---|---|
| Fixed | Retry every 500ms | Simple, low-traffic |
| Exponential | 500ms → 1s → 2s → 4s | Most cases — avoids thundering herd |
| Exponential + Jitter | Adds randomness to delay | High-traffic — prevents all clients retrying at same time |

### What to retry vs what not to retry

```
RETRY:                          DO NOT RETRY:
- Network timeout               - HTTP 400 Bad Request (client error)
- HTTP 503 Service Unavailable  - HTTP 401 Unauthorized
- HTTP 429 Too Many Requests    - HTTP 404 Not Found
- Connection refused            - Business logic errors (insufficient funds)
```

### Retry vs Circuit Breaker — how they work together
```
Retry:          handles transient failures — "try again a few times"
Circuit Breaker: handles sustained failures — "stop trying, service is down"

Order of execution:
CircuitBreaker (outer) → Retry (inner) → actual call

If circuit is OPEN → Retry never runs → fallback fires immediately
If circuit is CLOSED → Retry runs up to N times → if all fail, CB counts it as 1 failure
```

### Config in this project
```properties
# 3 attempts total (1 original + 2 retries)
resilience4j.retry.instances.fraud.max-attempts=3

# Exponential backoff: 500ms → 1000ms → 2000ms
resilience4j.retry.instances.fraud.wait-duration=500ms
resilience4j.retry.instances.fraud.enable-exponential-backoff=true
resilience4j.retry.instances.fraud.exponential-backoff-multiplier=2
```

### Implementation in this project
```java
@CircuitBreaker(name = "fraud", fallbackMethod = "fraudFallback")
@Retry(name = "fraud")  // runs inside the circuit breaker
public String callWithResilience(TransferInitiatedEvent event) {
    return fraudService.check(event.fromAccount(), event.toAccount());
}
// If this throws: Retry catches it, waits 500ms, tries again
// After 3 total failures: CircuitBreaker counts it as 1 failure
// After 5 CB failures: circuit OPENS, fallback fires immediately
```

### Interview one-liner
> "Retry handles temporary glitches — try a few times with exponential backoff. Circuit breaker handles sustained failures — after too many failures, stop trying entirely and fail fast. They work together: retry is the inner loop, circuit breaker is the outer guard."

---

## 7. Bulkhead

### What it is
Isolate resources so a failure in one part of the system **cannot consume resources** shared with other parts. Named after the watertight compartments in a ship hull — flooding one compartment doesn't sink the ship.

### The problem it solves
```
Without bulkhead:
All services share one thread pool (e.g., 200 threads).
Notification service gets slow → its requests pile up → 200 threads all blocked waiting for notifications.
Transfer processing has no threads left → entire app goes down.

With bulkhead:
Notification gets its own pool of 2 threads.
Notification gets slow → those 2 threads block → fallback fires → transfer processing unaffected.
```

### Two types

| Type | How it works |
|---|---|
| **Thread Pool Bulkhead** | Each component gets a dedicated thread pool. Best for async work. |
| **Semaphore Bulkhead** | Limits concurrent calls with a counter. Lighter weight, for sync work. |

### Config in this project
```properties
# Notification pool: max 2 threads, 5 queued requests
resilience4j.thread-pool-bulkhead.instances.notification.max-thread-pool-size=2
resilience4j.thread-pool-bulkhead.instances.notification.core-thread-pool-size=1
resilience4j.thread-pool-bulkhead.instances.notification.queue-capacity=5
```

### Implementation in this project
```java
@Component
public class NotificationDispatcher {

    // THREADPOOL type requires CompletableFuture return — it runs in the bulkhead pool
    @Bulkhead(name = "notification", type = Bulkhead.Type.THREADPOOL,
              fallbackMethod = "notificationFallback")
    public CompletableFuture<Void> dispatch(UUID transferId, String result) {
        return CompletableFuture.runAsync(() -> {
            notificationService.send(transferId, result); // runs in isolated pool
        });
    }

    // Pool full or service failed — log and continue, don't block the transfer
    public CompletableFuture<Void> notificationFallback(UUID transferId, String result, Throwable t) {
        log.warn("[BULKHEAD] Notification dropped for transfer: {}", transferId);
        return CompletableFuture.completedFuture(null);
    }
}
```

### Key rule
`@Bulkhead(type = THREADPOOL)` **must** return `CompletableFuture<>`. This is how Resilience4j submits the work to the isolated pool.

### Interview one-liner
> "The bulkhead limits how many resources one component can consume so a failure in one area can't starve another. It's like giving each service its own thread pool — a slow notification service can't steal threads from order processing."

---

## 8. Hashing

### What it is
A function that converts input of any size into a **fixed-size output** (the hash). Same input always produces the same hash. It is a one-way function — you cannot reverse a hash to get the original input.

### Common algorithms

| Algorithm | Output size | Use case |
|---|---|---|
| MD5 | 128 bits | Checksums (not security) |
| SHA-256 | 256 bits | Idempotency, data integrity |
| bcrypt | variable | Password storage (with salt) |
| MurmurHash | 32/128 bits | Hash maps, consistent hashing |

### Use cases in system design

**1. Idempotency keys** (in this project)
```
SHA-256("ACC001:ACC002:500.00") → "e64148a2..."
Store in Redis: idempotency:e64148a2 → transferId
Same request comes in → same hash → Redis hit → return original result
```

**2. Consistent hashing** (for sharding / load balancing)
```
Assign servers to a hash ring.
SHA-256(userId) % ring_size → always maps same user to same server.
Adding/removing servers only remaps a fraction of keys.
```

**3. Password storage**
```
Never store plaintext passwords.
Store bcrypt(password + salt).
On login: bcrypt(attempt + salt) and compare — never decrypt.
```

### Implementation in this project
```java
@Service
public class IdempotencyService {

    public Optional<String> findExisting(String from, String to, BigDecimal amount) {
        String key = "idempotency:" + hash(from, to, amount);
        String value = redis.opsForValue().get(key);    // Redis lookup
        return Optional.ofNullable(value);
    }

    public void store(String from, String to, BigDecimal amount, String transferId) {
        String key = "idempotency:" + hash(from, to, amount);
        redis.opsForValue().set(key, transferId, Duration.ofHours(24)); // 24h TTL
    }

    private String hash(String from, String to, BigDecimal amount) {
        String input = from + ":" + to + ":" + amount.toPlainString();
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] bytes = digest.digest(input.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(bytes);     // "e64148a2..."
    }
}
```

### Interview one-liner
> "Hashing maps any input to a fixed-size key. In system design it's used for idempotency (same request always produces the same key, detect duplicates in O(1)), consistent hashing (evenly distribute load across servers), and password storage (one-way, can't be reversed)."

---

## Cheat Sheet — Pattern Selection

| Problem | Pattern |
|---|---|
| Multiple clients talking to multiple services | **API Gateway** |
| Read-heavy system, reads and writes have different shapes | **CQRS** |
| Services calling each other directly creates coupling | **Event-Driven** |
| Downstream service is slow or unreliable | **Circuit Breaker** |
| Transient errors (network blip, timeout) | **Retry** |
| One slow component starving others of resources | **Bulkhead** |
| Same request arriving multiple times | **Hashing (idempotency)** |
| Distribute data or load evenly across nodes | **Hashing (consistent)** |

---

## Interview Phrases That Land Well

- *"I'd use a circuit breaker here so one failing dependency doesn't cascade and bring down the whole system."*
- *"With CQRS we get eventual consistency — the read model may lag by the time Kafka propagates the event, which is acceptable for a dashboard but not for a payment confirmation."*
- *"The bulkhead ensures notification failures can't starve transfer processing threads — they have completely isolated pools."*
- *"Publishing to Kafka instead of calling the service directly gives us two things: loose coupling and a durable event log we can replay if the consumer was down."*
- *"The gateway is the right place for auth — if you put it in every service you have to update 10 services every time the auth rules change."*
- *"Retry with exponential backoff reduces pressure on a recovering service — without backoff, all retrying clients hit at the same time and you get a thundering herd."*
