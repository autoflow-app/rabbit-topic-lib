# rabbit-topic-lib

A Spring Boot auto-configuration library that simplifies RabbitMQ producer and consumer creation using topic exchanges. It enforces a consistent naming convention, automatically declares queues, exchanges, and dead-letter queues, and provides built-in retry with exponential backoff.

---

## How it works

- Every event is published to a **topic exchange** named after the **publishing service**
- Consumers bind a dedicated queue to that exchange using a routing key
- Each queue has an associated **error queue** (dead-letter queue) where messages land after retries are exhausted
- All topology (exchanges, queues, bindings) is declared automatically on the first publish or consume call

### Naming convention

| Component | Pattern | Example |
|---|---|---|
| Exchange | `<publisherService>` | `order` |
| Routing key | `event.<service>.<action>.<entity>` | `event.order.create.order` |
| Queue | `<consumingService>.<routingKey>` | `store.event.order.create.order` |
| Error queue | `<queue>.error` | `store.event.order.create.order.error` |

---

## Requirements

- Java 21+
- Spring Boot 3.x
- RabbitMQ instance

---

## Installation

### 1. Add the GitHub Packages repository to your `pom.xml`

```xml
<repositories>
    <repository>
        <id>autoflow-github</id>
        <url>https://maven.pkg.github.com/autoflow-app/rabbit-topic-lib</url>
    </repository>
</repositories>
```

### 2. Add the dependency (check the correct version before add)

```xml
<dependency>
    <groupId>com.autoflow</groupId>
    <artifactId>rabbit-topic-lib</artifactId>
    <version>0.0.5-SNAPSHOT</version>
</dependency>
```

### 3. Configure local Maven authentication

Create or edit `~/.m2/settings.xml` on your machine (and on any CI/CD runner that needs to resolve the dependency):

```xml
<settings>
    <servers>
        <server>
            <id>autoflow-github</id>
            <username>YOUR_GITHUB_USERNAME</username>
            <password>YOUR_PERSONAL_ACCESS_TOKEN</password>
        </server>
    </servers>
</settings>
```

> The `<id>` value must be identical in both `pom.xml` and `settings.xml`.

#### Generating a Personal Access Token

1. Go to GitHub → Settings → Developer settings → Personal access tokens → Tokens (classic)
2. Click **Generate new token**
3. Enable the following scopes:
   - `repo` — required for private repositories
   - `read:packages` — required to download packages
4. Copy the token and paste it as the `<password>` value in `settings.xml`

---

## Configuration

Add the following properties to your `application.yml` (or `application.properties`):

```yaml
rabbit:
  topic:
    host: localhost
    port: 5672
    username: guest
    password: guest
    retry-max-attempts: 3
    retry-initial-interval-ms: 1000
    retry-multiplier: 2.0
    retry-max-interval-ms: 10000
```

All properties are optional — the values above are the defaults.

> If your project already configures a `ConnectionFactory`, `RabbitTemplate`, or `RabbitAdmin` bean, the library will use yours instead of creating its own.

---

## Usage

### Publishing an event

Inject `TopicPublisher` and call `publish` with the exchange (publisher service name), routing key, and payload:

```java
@Service
public class OrderService {

    private final TopicPublisher publisher;

    public OrderService(TopicPublisher publisher) {
        this.publisher = publisher;
    }

    public void placeOrder(Order order) {
        publisher.publish("order", "event.order.create.order", order);
    }
}
```

The exchange is declared automatically on the first call.

---

### Consuming an event

Use `TopicBinding.of(publisherService, routingKey, consumingService)` to describe the binding, then call `consumer.consume()` inside a `@PostConstruct` method:

```java
@Component
public class StoreEventHandler {

    private final TopicConsumer consumer;

    public StoreEventHandler(TopicConsumer consumer) {
        this.consumer = consumer;
    }

    @PostConstruct
    public void start() {
        consumer.consume(
                TopicBinding.of("order", "event.order.create.order", "store"),
                OrderEvent.class,
                this::handleOrder
        );
    }

    private void handleOrder(OrderEvent event) {
        // business logic — throw any exception to trigger retry → error queue
    }
}
```

This will automatically create:
- Exchange: `order`
- Queue: `store.event.order.create.order`
- Error queue: `store.event.order.create.order.error`
- All necessary bindings

---

### Listening to the error queue

To monitor messages that failed all retry attempts:

```java
@PostConstruct
public void start() {
    TopicBinding binding = TopicBinding.of("order", "event.order.create.order", "store");

    consumer.consume(binding, OrderEvent.class, this::handleOrder);

    consumer.listen(binding.dlqName(), OrderEvent.class, failed -> {
        // log, alert, or store the failed message
    });
}
```

---

### Fan-out (multiple consumers for the same event)

Each service that calls `TopicBinding.of("order", "event.order.create.order", "<serviceName>")` gets its **own independent queue** and receives a separate copy of every message. Services never compete with each other.

```
order exchange
    └── event.order.create.order
            ├── store.event.order.create.order       (store service)
            ├── invoice.event.order.create.order     (invoice service)
            └── shipping.event.order.create.order    (shipping service)
```

---

## Retry behaviour

When a consumer throws an exception the library retries automatically using exponential backoff:

| Attempt | Delay |
|---|---|
| 1st retry | 1 000 ms |
| 2nd retry | 2 000 ms |
| 3rd retry | 4 000 ms (capped at `retryMaxIntervalMs`) |

After all attempts are exhausted the message is dead-lettered to the error queue and **not requeued**.

Deserialization failures skip retries entirely and go directly to the error queue.

---

## TopicBinding reference

```java
TopicBinding binding = TopicBinding.of("order", "event.order.create.order", "store");

binding.exchange();    // "order"
binding.routingKey();  // "event.order.create.order"
binding.queueName();   // "store.event.order.create.order"
binding.dlqName();     // "store.event.order.create.order.error"
binding.dlxName();     // "order"  (same exchange used as dead-letter exchange)
```

---

## GitHub Actions — consuming project CI

If a consuming project also runs on GitHub Actions and needs to resolve this dependency, add a settings configuration step before the Maven build:

```yaml
- name: Configure GitHub Packages auth
  run: |
    mkdir -p ~/.m2
    cat > ~/.m2/settings.xml << EOF
    <settings>
      <servers>
        <server>
          <id>autoflow-github</id>
          <username>${{ github.actor }}</username>
          <password>${{ secrets.GITHUB_TOKEN }}</password>
        </server>
      </servers>
    </settings>
    EOF
```

Both repositories must belong to the same GitHub organization (`autoflow-app`) for the automatic `GITHUB_TOKEN` to have `read:packages` access — no manual secret configuration is needed in that case.

If the consuming repository belongs to a **different organization or a personal account**, the automatic `GITHUB_TOKEN` will not have access. In that case, create a Personal Access Token with `repo` and `read:packages` scopes, add it as a secret in the consuming repository (e.g. `AUTOFLOW_PACKAGES_TOKEN`), and reference it in the workflow:

```yaml
- name: Configure GitHub Packages auth
  run: |
    mkdir -p ~/.m2
    cat > ~/.m2/settings.xml << EOF
    <settings>
      <servers>
        <server>
          <id>autoflow-github</id>
          <username>${{ github.actor }}</username>
          <password>${{ secrets.AUTOFLOW_PACKAGES_TOKEN }}</password>
        </server>
      </servers>
    </settings>
    EOF
```
