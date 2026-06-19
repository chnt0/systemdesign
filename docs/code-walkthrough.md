# Code Walkthrough — Cómo funciona cada patrón en este proyecto

Este documento explica línea por línea qué hace cada archivo y por qué existe.
La idea es que puedas leer el código y entender el patrón al mismo tiempo.

---

## Flujo completo de una transferencia

Antes de ver cada patrón por separado, este es el camino que recorre una sola petición `POST /api/transfers` de principio a fin:

```
Cliente
  │
  ▼
[GatewayFilter]              ← valida X-Client-ID header  (API Gateway)
  │
  ▼
[TransferController]         ← recibe el JSON, crea un TransferCommand
  │
  ▼
[TransferCommandHandler]
  ├─ IdempotencyService      ← SHA-256 del request, busca en Redis  (Hashing)
  ├─ TransferRepository      ← guarda en write_schema.transfers      (CQRS Write)
  ├─ TransferViewRepository  ← inicializa en read_schema.transfer_views (CQRS Read)
  ├─ IdempotencyService      ← guarda la llave en Redis              (Hashing)
  └─ TransferEventProducer   ← publica TransferInitiatedEvent a Kafka (Event-Driven)
         │
         ▼ (asíncrono — Kafka)
[FraudCheckConsumer]         ← consume transfer.initiated
  └─ [FraudCallWrapper]
       ├─ @CircuitBreaker    ← si hay fallas, abre el circuito       (Circuit Breaker)
       └─ @Retry             ← reintenta hasta 3 veces               (Retry)
            └─ FraudService  ← lógica de fraude (APPROVED/REJECTED)
         │
         ▼
  TransferEventProducer      ← publica FraudCheckedEvent a Kafka     (Event-Driven)
         │
         ├───────────────────────────────────┐
         ▼                                   ▼
[ReadModelUpdaterConsumer]        [NotificationConsumer]
 actualiza read_schema             └─ [NotificationDispatcher]
 (CQRS eventual consistency)            @Bulkhead → pool aislado     (Bulkhead)
```

---

## 1. API Gateway — `GatewayFilter.java`

**Ruta:** `src/main/java/.../gateway/GatewayFilter.java`

```java
@Component
public class GatewayFilter extends OncePerRequestFilter {
```

`OncePerRequestFilter` es una clase de Spring que garantiza que el filtro corra **exactamente una vez por request**, sin importar cuántos forwards o includes haya internamente.

```java
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {

        String uri = request.getRequestURI();
        String method = request.getMethod();
        String clientId = request.getHeader("X-Client-ID");

        log.info("[API-GATEWAY] → {} {} | X-Client-ID: {}", method, uri, clientId);
```

Lo primero que hace es loggear **toda** petición entrante. En producción, aquí agregarías el trace ID, el tiempo de inicio, el IP del cliente, etc.

```java
        // Admin endpoints bypass client authentication
        if (uri.startsWith("/admin")) {
            chain.doFilter(request, response);
            return;
        }
```

Los endpoints `/admin/**` son para uso interno (demo). Pasan directo sin validar el header. En producción, estos tendrían su propio mecanismo de autenticación (ej. IP whitelist).

```java
        if (clientId == null || clientId.isBlank()) {
            log.warn("[API-GATEWAY] Rejected request — missing X-Client-ID header. URI: {}", uri);
            response.sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing required header: X-Client-ID");
            return;  // ← la cadena se corta aquí, el request nunca llega al controller
        }

        chain.doFilter(request, response);  // ← pasa al siguiente filtro o controller
        log.info("[API-GATEWAY] ← {} {} | Response status: {}", method, uri, response.getStatus());
    }
}
```

Si falta el header, el request **muere aquí**. El controller nunca se llama. El log de respuesta (`←`) se imprime después de que el controller termina, dándonos el tiempo total de procesamiento.

**Por qué existe esta clase separada y no está en el controller:**
Porque la autenticación es una responsabilidad transversal. Si la pones en el controller, tienes que copiarla en cada controller que crees. Con un filtro, la defines una vez.

---

## 2. CQRS — Lado escritura

### `TransferCommand.java`

**Ruta:** `src/main/java/.../transfer/command/TransferCommand.java`

```java
public record TransferCommand(String fromAccount, String toAccount, BigDecimal amount) {}
```

Un `record` de Java es inmutable por diseño. Un **Command** representa una intención: "quiero que pase esto". No contiene lógica, solo datos. Es el mensaje que el controller envía al handler.

---

### `Transfer.java` — La entidad de escritura

**Ruta:** `src/main/java/.../transfer/command/Transfer.java`

```java
@Entity
@Table(name = "transfers", schema = "write_schema")  // ← schema separado para escritura
public class Transfer {
    @Id
    private UUID id;
    private String fromAccount;
    private String toAccount;
    private BigDecimal amount;
    private String status;
    private LocalDateTime createdAt;
    // ...
}
```

`@Table(schema = "write_schema")` hace que Hibernate escriba en `write_schema.transfers`, no en la tabla por defecto. Esta entidad **nunca es leída por endpoints de consulta**. Es la fuente de verdad: lo que pasó realmente.

El schema se crea en `src/main/resources/schema.sql`:

```sql
CREATE SCHEMA IF NOT EXISTS write_schema;
CREATE TABLE IF NOT EXISTS write_schema.transfers (
    id           UUID         PRIMARY KEY,
    from_account VARCHAR(20)  NOT NULL,
    -- ...
    status       VARCHAR(30)  NOT NULL
);
```

---

### `TransferCommandHandler.java` — El corazón del write side

**Ruta:** `src/main/java/.../transfer/command/TransferCommandHandler.java`

```java
@Transactional
public TransferResult handle(TransferCommand command) {
```

`@Transactional` envuelve toda esta función en una transacción de base de datos. Si algo falla a mitad, todo se hace rollback.

```java
    // Paso 1: Hashing — ¿ya existe esta transferencia?
    Optional<String> existing = idempotencyService.findExisting(
            command.fromAccount(), command.toAccount(), command.amount());
    if (existing.isPresent()) {
        return new TransferResult(UUID.fromString(existing.get()), "DUPLICATE");
    }
```

Lo primero que hace es preguntar a Redis: "¿ya procesé esta transferencia exacta?". Si sí, devuelve el ID original sin crear nada nuevo.

```java
    UUID id = UUID.randomUUID();

    // Paso 2: CQRS Write — guarda en write_schema
    Transfer transfer = new Transfer(id, command.fromAccount(), command.toAccount(),
            command.amount(), "INITIATED", LocalDateTime.now());
    transferRepository.save(transfer);
```

Genera un ID único y persiste en `write_schema.transfers`. Esta es la **fuente de verdad**.

```java
    // Paso 3: CQRS Read — inicializa en read_schema (status = INITIATED, fraude = null)
    TransferView view = new TransferView(id, command.fromAccount(), command.toAccount(),
            command.amount(), "INITIATED", null, LocalDateTime.now());
    viewRepository.save(view);
```

Crea la entrada inicial en el read model. `fraudResult` es `null` porque el fraude aún no se ha verificado — eso pasa de forma asíncrona por Kafka. Aquí empieza la **consistencia eventual**.

```java
    // Paso 4: Hashing — guarda la llave de idempotencia
    idempotencyService.store(command.fromAccount(), command.toAccount(), command.amount(), id.toString());

    // Paso 5: Event-Driven — publica evento, el fraude ocurre de forma asíncrona
    eventProducer.publishTransferInitiated(
            new TransferInitiatedEvent(id, command.fromAccount(), command.toAccount(), command.amount()));

    return new TransferResult(id, "INITIATED");  // ← responde inmediatamente
}
```

Publica el evento y **devuelve la respuesta al cliente sin esperar** a que el fraude se verifique. La transferencia se inició exitosamente — el resultado del fraude llegará después vía Kafka.

---

## 3. CQRS — Lado lectura

### `TransferView.java` — La entidad de lectura

**Ruta:** `src/main/java/.../transfer/query/TransferView.java`

```java
@Entity
@Table(name = "transfer_views", schema = "read_schema")  // ← schema separado para lectura
public class TransferView {
    @Id
    private UUID id;
    private String fromAccount;
    private String toAccount;
    private BigDecimal amount;
    private String status;
    private String fraudResult;   // ← campo extra que el write model no tiene
    private LocalDateTime updatedAt;

    // setters para poder actualizar desde el consumer
    public void setStatus(String status) { this.status = status; }
    public void setFraudResult(String fraudResult) { this.fraudResult = fraudResult; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
```

La diferencia con `Transfer.java`:
- Tiene `fraudResult` — el write model no lo necesita, el read model sí (para mostrarlo al cliente)
- Tiene setters — porque se actualiza vía eventos de Kafka
- Vive en `read_schema.transfer_views` — schema completamente separado

---

### `ReadModelUpdaterConsumer.java` — El que cierra el ciclo CQRS

**Ruta:** `src/main/java/.../events/ReadModelUpdaterConsumer.java`

```java
@KafkaListener(topics = "transfer.fraud.checked", groupId = "read-model-group",
        containerFactory = "kafkaListenerContainerFactory")
public void consume(FraudCheckedEvent event) {
```

`groupId = "read-model-group"` es importante: este consumer group recibe **todos** los mensajes del topic. Si hubiera múltiples instancias de este consumer en el mismo grupo, Kafka repartiría las particiones entre ellas (para escalar).

```java
    viewRepository.findById(event.transferId()).ifPresent(view -> {
        view.setStatus(event.result());        // APPROVED / REJECTED / PENDING_MANUAL_REVIEW
        view.setFraudResult(event.result());
        view.setUpdatedAt(LocalDateTime.now());
        viewRepository.save(view);             // actualiza read_schema.transfer_views
    });
}
```

Cuando llega el evento de fraude, busca la vista en `read_schema` y la actualiza. Este es el **momento de consistencia eventual**: entre el `POST` y este update, `GET /transfers/{id}` devuelve `status: INITIATED`. Después de este update, devuelve `status: APPROVED`.

---

## 4. Event-Driven Architecture

### `TransferInitiatedEvent.java` y `FraudCheckedEvent.java`

**Ruta:** `src/main/java/.../events/`

```java
// Los eventos son records inmutables — describen algo que ya pasó
public record TransferInitiatedEvent(
        UUID transferId,
        String fromAccount,
        String toAccount,
        BigDecimal amount
) {}

public record FraudCheckedEvent(
        UUID transferId,
        String result    // "APPROVED", "REJECTED", "PENDING_MANUAL_REVIEW"
) {}
```

Los eventos usan `record` de Java porque son **inmutables** — representan un hecho del pasado. No se modifican, no tienen setters.

---

### `TransferEventProducer.java` — El que publica

**Ruta:** `src/main/java/.../events/TransferEventProducer.java`

```java
@Component
public class TransferEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void publishTransferInitiated(TransferInitiatedEvent event) {
        kafkaTemplate.send(
            "transfer.initiated",           // topic
            event.transferId().toString(),  // key — Kafka usa esto para determinar la partición
            event                           // value — se serializa a JSON automáticamente
        );
    }
```

El productor **no sabe** quién consume este evento. No importa si hay 0 consumers o 10. Publica y listo. Eso es el desacoplamiento.

La llave (`event.transferId().toString()`) garantiza que todos los eventos de la misma transferencia vayan a la misma partición de Kafka, preservando el orden por transferencia.

---

### `KafkaConfig.java` — La infraestructura de Kafka

**Ruta:** `src/main/java/.../config/KafkaConfig.java`

```java
@Configuration
@EnableKafka  // ← activa el procesamiento de @KafkaListener
public class KafkaConfig {

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        JsonSerializer<Object> valueSerializer = new JsonSerializer<>();
        valueSerializer.setAddTypeInfo(true);  // ← agrega header __TypeId__ al mensaje
        // ...
    }
```

`setAddTypeInfo(true)` es la clave. Cuando se serializa un `TransferInitiatedEvent`, Kafka agrega un header:
```
__TypeId__ = com.system.design.systemdesign.events.TransferInitiatedEvent
```

El consumer lee este header y sabe a qué clase deserializar. Sin esto, llegaría un `LinkedHashMap` genérico en vez del tipo correcto.

```java
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        JsonDeserializer<Object> valueDeserializer = new JsonDeserializer<>(Object.class);
        valueDeserializer.addTrustedPackages("com.system.design.systemdesign.events");
        // ...
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        return factory;
    }
```

`addTrustedPackages` es una medida de seguridad: solo se permite deserializar clases de los paquetes autorizados. Sin esto, un mensaje malicioso podría intentar deserializar una clase arbitraria.

`kafkaListenerContainerFactory` es el bean que todos los `@KafkaListener` usan (referenciado como `containerFactory = "kafkaListenerContainerFactory"`).

```java
    @Bean
    public NewTopic transferInitiatedTopic() {
        return TopicBuilder.name("transfer.initiated").partitions(1).replicas(1).build();
    }
```

Spring Boot crea estos topics en Kafka al arrancar si no existen. `partitions(1)` significa que solo hay una partición — para escalar pondrías más y podrías tener múltiples consumers en el mismo grupo.

---

## 5. Circuit Breaker + 6. Retry

### `FraudService.java` — El servicio externo simulado

**Ruta:** `src/main/java/.../fraud/FraudService.java`

```java
@Service
public class FraudService {

    private final AtomicBoolean failureEnabled = new AtomicBoolean(false);
```

`AtomicBoolean` es thread-safe — múltiples threads pueden leer/escribir este valor sin condiciones de carrera. Lo usamos porque el endpoint `/admin/toggle-fraud-failure` puede llamarse desde un thread mientras otro thread está ejecutando `check()`.

```java
    public String check(String fromAccount, String toAccount) {
        if (failureEnabled.get()) {
            throw new RuntimeException("Fraud service temporarily unavailable");
            // ← esto activa el Retry y eventualmente el Circuit Breaker
        }
        if ("BLOCKED".equals(fromAccount)) {
            return "REJECTED";
        }
        return "APPROVED";
    }
```

En producción esto sería una llamada HTTP a un servicio externo. Aquí lo simulamos con un boolean para poder demostrar el Circuit Breaker sin necesitar un servicio real.

---

### `FraudCallWrapper.java` — El Circuit Breaker y Retry

**Ruta:** `src/main/java/.../events/FraudCallWrapper.java`

```java
@Component  // ← bean separado de FraudCheckConsumer — CRÍTICO para que AOP funcione
public class FraudCallWrapper {
```

**Por qué es un bean separado:** Spring implementa `@CircuitBreaker` y `@Retry` usando AOP (Aspect-Oriented Programming). AOP funciona creando un proxy alrededor del bean. Si llamas `this.callWithResilience()` desde la misma clase, llamas directamente al objeto, saltándote el proxy. Al poner el método en un bean separado, la llamada pasa siempre por el proxy.

```java
    @CircuitBreaker(name = "fraud", fallbackMethod = "fraudFallback")
    @Retry(name = "fraud")
    public String callWithResilience(TransferInitiatedEvent event) {
        return fraudService.check(event.fromAccount(), event.toAccount());
    }
```

El orden de ejecución es de afuera hacia adentro:
```
@CircuitBreaker (externo)
    └── @Retry (interno)
            └── fraudService.check()
```

Si `fraudService.check()` lanza una excepción:
1. `@Retry` la captura → espera 500ms → reintenta
2. Si los 3 intentos fallan → `@Retry` propaga la excepción
3. `@CircuitBreaker` recibe la excepción → cuenta como falla
4. Si llega al umbral → abre el circuito → llama `fraudFallback`

```java
    public String fraudFallback(TransferInitiatedEvent event, Exception e) {
        log.warn("[CIRCUIT-BREAKER] Circuit OPEN — fallback activated ...");
        return "PENDING_MANUAL_REVIEW";
    }
```

El fallback tiene la misma firma que el método original más `Exception` al final. Devuelve `"PENDING_MANUAL_REVIEW"` en vez de fallar — la transferencia no se pierde, queda para revisión manual.

**Configuración en `application.properties`:**

```properties
# Abre el circuito si el 100% de las últimas 5 llamadas fallan
resilience4j.circuitbreaker.instances.fraud.sliding-window-size=5
resilience4j.circuitbreaker.instances.fraud.failure-rate-threshold=100

# El circuito permanece OPEN durante 10 segundos
resilience4j.circuitbreaker.instances.fraud.wait-duration-in-open-state=10s

# En HALF_OPEN, permite pasar 1 llamada de prueba
resilience4j.circuitbreaker.instances.fraud.permitted-number-of-calls-in-half-open-state=1

# 3 intentos con backoff: 500ms → 1000ms → 2000ms
resilience4j.retry.instances.fraud.max-attempts=3
resilience4j.retry.instances.fraud.wait-duration=500ms
resilience4j.retry.instances.fraud.enable-exponential-backoff=true
resilience4j.retry.instances.fraud.exponential-backoff-multiplier=2
```

---

### `FraudCheckConsumer.java` — Quién orquesta el flujo de fraude

**Ruta:** `src/main/java/.../events/FraudCheckConsumer.java`

```java
@KafkaListener(topics = "transfer.initiated", groupId = "fraud-group",
        containerFactory = "kafkaListenerContainerFactory")
public void consume(TransferInitiatedEvent event) {
    // Llama al wrapper — el Circuit Breaker y Retry están en el wrapper, no aquí
    String result = fraudCallWrapper.callWithResilience(event);
    // El resultado puede ser APPROVED, REJECTED, o PENDING_MANUAL_REVIEW (fallback)
    eventProducer.publishFraudChecked(new FraudCheckedEvent(event.transferId(), result));
}
```

Este consumer no sabe nada de Circuit Breaker ni Retry — esa es responsabilidad de `FraudCallWrapper`. El consumer solo sabe que necesita un resultado de fraude para publicar el siguiente evento.

---

## 7. Bulkhead

### `NotificationDispatcher.java` — El pool aislado

**Ruta:** `src/main/java/.../notification/NotificationDispatcher.java`

```java
@Component
public class NotificationDispatcher {

    @Bulkhead(name = "notification", type = Bulkhead.Type.THREADPOOL,
              fallbackMethod = "notificationFallback")
    public CompletableFuture<Void> dispatch(UUID transferId, String result) {
        return CompletableFuture.runAsync(() -> {
            notificationService.send(transferId, result);
        });
    }
```

`THREADPOOL` hace que este método corra en el thread pool del bulkhead, **no en el thread del caller**. El consumer de Kafka que llama a `dispatch()` regresa inmediatamente. La notificación ocurre en otro thread del pool aislado.

`CompletableFuture<Void>` es obligatorio cuando usas `type = THREADPOOL`. Resilience4j necesita esta firma para poder controlar el pool.

```java
    public CompletableFuture<Void> notificationFallback(UUID transferId, String result, Throwable t) {
        log.warn("[BULKHEAD] Notification dropped — pool saturated or failed for transfer: {}", transferId);
        return CompletableFuture.completedFuture(null);  // ← éxito vacío, no falla
    }
```

Si el pool tiene 2 threads ocupados y la queue de 5 está llena → `BulkheadFullException` → este fallback se llama → loggeamos y seguimos. La transferencia continúa normalmente.

**Configuración en `application.properties`:**

```properties
# Pool de notificaciones completamente aislado
resilience4j.thread-pool-bulkhead.instances.notification.max-thread-pool-size=2
resilience4j.thread-pool-bulkhead.instances.notification.core-thread-pool-size=1
resilience4j.thread-pool-bulkhead.instances.notification.queue-capacity=5
```

---

### `NotificationConsumer.java` — Quién llama al dispatcher

**Ruta:** `src/main/java/.../events/NotificationConsumer.java`

```java
@KafkaListener(topics = "transfer.fraud.checked", groupId = "notification-group",
        containerFactory = "kafkaListenerContainerFactory")
public void consume(FraudCheckedEvent event) {
    notificationDispatcher.dispatch(event.transferId(), event.result())
            .exceptionally(e -> {
                log.error("[BULKHEAD] Notification async error ...");
                return null;
            });
}
```

Mismo topic (`transfer.fraud.checked`) que `ReadModelUpdaterConsumer` pero **diferente `groupId`** (`notification-group` vs `read-model-group`). Kafka entrega **cada mensaje a todos los grupos** — así los dos consumers reciben todos los eventos independientemente.

---

## 8. Hashing — `IdempotencyService.java`

**Ruta:** `src/main/java/.../hashing/IdempotencyService.java`

```java
@Service
public class IdempotencyService {

    private static final String PREFIX = "idempotency:";
    private static final Duration TTL = Duration.ofHours(24);

    private final StringRedisTemplate redis;
```

`StringRedisTemplate` es un cliente de Redis de Spring especializado en `String → String`. Más eficiente que el genérico `RedisTemplate` para nuestro caso.

```java
    public Optional<String> findExisting(String fromAccount, String toAccount, BigDecimal amount) {
        String key = PREFIX + hash(fromAccount, toAccount, amount);
        String value = redis.opsForValue().get(key);  // ← O(1) lookup en Redis
        return Optional.ofNullable(value);
    }
```

La búsqueda es `O(1)` — Redis es un hash map en memoria. No importa si hay un millón de transferencias en Redis, esta búsqueda tarda lo mismo.

```java
    public void store(String fromAccount, String toAccount, BigDecimal amount, String transferId) {
        String key = PREFIX + hash(fromAccount, toAccount, amount);
        redis.opsForValue().set(key, transferId, TTL);  // ← guarda con expiración de 24h
    }
```

El TTL de 24h hace que la llave expire automáticamente. Sin esto, Redis crecería indefinidamente. 24h cubre el caso de "el usuario envió el mismo request dos veces en el mismo día" sin guardar datos para siempre.

```java
    private String hash(String fromAccount, String toAccount, BigDecimal amount) {
        String input = fromAccount + ":" + toAccount + ":" + amount.toPlainString();
        // input ejemplo: "ACC001:ACC002:500.00"

        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] bytes = digest.digest(input.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(bytes);
        // resultado ejemplo: "e64148a2843502799f205c7497bf33a6096bb642be03cd782ca89c79e69f376b"
    }
```

`toPlainString()` en vez de `toString()` es importante: `new BigDecimal("500")` tiene `toString() = "500"` pero `new BigDecimal("5E+2")` tiene `toString() = "5E+2"`. Con `toPlainString()` ambos dan `"500"` — el mismo hash.

`SHA-256` produce siempre 256 bits (64 caracteres hex). Da igual que el input tenga 10 o 10,000 caracteres — el hash siempre mide igual.

---

## Infraestructura — `schema.sql`

**Ruta:** `src/main/resources/schema.sql`

```sql
-- Dos schemas en la misma base de datos — la separación física de CQRS
CREATE SCHEMA IF NOT EXISTS write_schema;
CREATE SCHEMA IF NOT EXISTS read_schema;

-- Write side: solo lo necesario para procesar la transferencia
CREATE TABLE IF NOT EXISTS write_schema.transfers (
    id           UUID         PRIMARY KEY,
    from_account VARCHAR(20)  NOT NULL,
    to_account   VARCHAR(20)  NOT NULL,
    amount       DECIMAL(15,2) NOT NULL,
    status       VARCHAR(30)  NOT NULL,
    created_at   TIMESTAMP    NOT NULL
);

-- Read side: incluye fraud_result para mostrarlo al cliente
-- Campos NOT NULL no están aquí porque se populan vía eventos (eventual consistency)
CREATE TABLE IF NOT EXISTS read_schema.transfer_views (
    id           UUID         PRIMARY KEY,
    from_account VARCHAR(20),
    to_account   VARCHAR(20),
    amount       DECIMAL(15,2),
    status       VARCHAR(30),
    fraud_result VARCHAR(30),   -- ← no existe en write_schema
    updated_at   TIMESTAMP
);
```

El archivo se ejecuta automáticamente al arrancar gracias a:
```properties
spring.sql.init.mode=always
spring.jpa.hibernate.ddl-auto=none        # Hibernate no toca el schema
spring.jpa.defer-datasource-initialization=true  # espera a que schema.sql corra primero
```

---

## Resumen — Qué archivo hace qué

| Archivo | Patrón | Responsabilidad |
|---|---|---|
| `GatewayFilter.java` | API Gateway | Valida X-Client-ID, loggea toda petición |
| `TransferController.java` | API Gateway | Punto de entrada HTTP, convierte JSON → Command |
| `TransferCommand.java` | CQRS | Objeto de intención inmutable (solo datos) |
| `Transfer.java` | CQRS Write | Entidad en `write_schema.transfers` |
| `TransferCommandHandler.java` | CQRS + Hashing + Event-Driven | Orquesta el flujo de escritura completo |
| `TransferView.java` | CQRS Read | Entidad en `read_schema.transfer_views` |
| `TransferQueryHandler.java` | CQRS Read | Consulta solo el read model |
| `ReadModelUpdaterConsumer.java` | CQRS + Event-Driven | Actualiza read model vía evento Kafka |
| `TransferInitiatedEvent.java` | Event-Driven | Evento: "se inició una transferencia" |
| `FraudCheckedEvent.java` | Event-Driven | Evento: "el fraude fue verificado" |
| `TransferEventProducer.java` | Event-Driven | Publica eventos a Kafka |
| `FraudCheckConsumer.java` | Event-Driven | Consume `transfer.initiated`, orquesta fraude |
| `NotificationConsumer.java` | Event-Driven + Bulkhead | Consume `transfer.fraud.checked`, dispara notificación |
| `FraudCallWrapper.java` | Circuit Breaker + Retry | Bean separado para que AOP funcione |
| `FraudService.java` | Circuit Breaker + Retry | Servicio simulado con toggle de falla |
| `NotificationDispatcher.java` | Bulkhead | Pool de threads aislado para notificaciones |
| `NotificationService.java` | Bulkhead | Servicio simulado con toggle de falla |
| `IdempotencyService.java` | Hashing | SHA-256 + Redis para detectar duplicados |
| `KafkaConfig.java` | Event-Driven | Factories y topics de Kafka (sin auto-config en Boot 4.x) |
| `schema.sql` | CQRS | Crea `write_schema` y `read_schema` en PostgreSQL |
| `application.properties` | Todos | Configura DB, Kafka, Redis, Resilience4j |
