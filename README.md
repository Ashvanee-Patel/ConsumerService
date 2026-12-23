# Kafka Notification System

An event-driven demo built with two Spring Boot services and Apache Kafka running in Docker.

A REST call to **ProducerService** publishes a `CustomerEvent` to Kafka. **ConsumerService** listens to the same topic and reacts to the event (for example, sending a notification). The two services never call each other directly. Kafka sits between them.

## Table of contents

- [Tech stack](#tech-stack)
- [Architecture](#architecture)
- [Request flow](#request-flow)
- [Ports and listeners](#ports-and-listeners)
- [Project structure](#project-structure)
- [Configuration](#configuration)
- [Getting started](#getting-started)
- [Testing](#testing)
- [How it works in detail](#how-it-works-in-detail)
- [Troubleshooting](#troubleshooting)
- [Next steps](#next-steps)

## Tech stack

| Area | Technology |
|---|---|
| Language | Java 25 |
| Framework | Spring Boot 4.2.0, Spring for Apache Kafka 4.2.0 |
| Messaging | Apache Kafka 4.x (KRaft mode, no ZooKeeper) |
| Kafka UI | provectuslabs/kafka-ui |
| Build | Gradle |
| Other | Lombok, Docker Compose |

## Architecture

```mermaid
flowchart LR
    client["Client<br/>Postman / curl"]

    subgraph host["Your machine"]
        producer["ProducerService<br/>Spring Boot, port 8080"]
        consumer["ConsumerService<br/>Spring Boot, no web port"]
        browser["Browser"]
    end

    subgraph docker["Docker network: kafka-net"]
        kafka["Kafka broker<br/>topic: customer-topic"]
        ui["Kafka UI<br/>host port 7575"]
    end

    client -->|"POST /customers/send"| producer
    producer -->|"publish<br/>localhost:29092"| kafka
    kafka -->|"poll<br/>localhost:29092"| consumer
    ui -->|"kafka:9092"| kafka
    browser -->|"localhost:7575"| ui
```

Kafka and Kafka UI run in Docker. Both Spring Boot services run on your machine (from IntelliJ or the command line) and reach the broker through the published port `29092`.

### Components

| Component | Role |
|---|---|
| ProducerService | Exposes a REST endpoint, converts JSON to `CustomerEvent`, publishes it to `customer-topic`. Also creates the topic on startup. |
| Kafka broker | Stores events in `customer-topic` and serves producers and consumers. Runs as a single node in KRaft mode (broker and controller in one). |
| ConsumerService | Subscribes to `customer-topic` and runs the notification logic for each event. |
| Kafka UI | Web UI to inspect topics, messages, consumer groups and brokers. |

## Request flow

```mermaid
sequenceDiagram
    participant C as Client (Postman)
    participant CC as CustomerController
    participant CP as CustomerProducer
    participant KT as KafkaTemplate
    participant K as Kafka (customer-topic)
    participant CO as CustomerConsumer

    C->>CC: POST /customers/send (JSON)
    CC->>CP: send(CustomerEvent)
    CP->>KT: send("customer-topic", key, event)
    KT->>K: serialize to JSON and append
    K-->>CP: acknowledgement (callback logs "Message sent")
    CC-->>C: 200 "Message Published"
    K->>CO: poll returns the event
    CO->>CO: consume(CustomerEvent) and notify
```

### Step by step

| Step | Where | What happens |
|---|---|---|
| 1 | Client | Sends `POST /customers/send` with a JSON body. |
| 2 | `CustomerController.sendMessage()` | Spring converts the JSON into a `CustomerEvent` through `@RequestBody`, then calls the producer. |
| 3 | `CustomerProducer.send()` | Chooses the topic `customer-topic` and uses `customerId` as the message key. |
| 4 | `kafkaTemplate.send()` | The key goes through `StringSerializer`, the value through `JsonSerializer`. The message is sent to `localhost:29092`. |
| 5 | Kafka broker | Appends the message to `customer-topic`. The producer callback logs `Message sent: ...` and the controller returns `Message Published`. |
| 6 | `CustomerConsumer.consume()` | The `@KafkaListener` thread receives the message and the JSON deserializer rebuilds a `CustomerEvent`. This runs independently of the HTTP request. |
| 7 | Notification logic | Currently logs a message per action (`CREATE`, `UPDATE`, `DELETE`). This is where email, SMS or push code goes. |

The HTTP call returns as soon as the message is handed to Kafka. Steps 6 and 7 happen afterward, so a slow notification never slows down the API.

## Ports and listeners

The Kafka container has two listeners so that both your machine and other containers can connect.

| Listener | Container port | Advertised address | Used by |
|---|---|---|---|
| `PLAINTEXT` | 9092 | `kafka:9092` | Containers on `kafka-net` (Kafka UI) |
| `PLAINTEXT_HOST` | 29092 | `localhost:29092` | Apps on your machine (both Spring Boot services) |
| `CONTROLLER` | 9093 | internal | KRaft controller traffic |

| Service | Port | Notes |
|---|---|---|
| ProducerService | 8080 | REST API |
| ConsumerService | none | Listener only, no web server |
| Kafka (from host) | 29092 | Published in `docker-compose.yml` |
| Kafka UI | 7575 | Mapped to port 8080 inside the container |

## Project structure

```text
ProducerService/
├── docker/
│   └── docker-compose.yml
├── image/
├── src/main/java/Notification/NotificationService/
│   ├── controller/CustomerController.java
│   ├── dto/CustomerEvent.java
│   ├── CustomerProducer.java
│   └── ProducerServiceApplication.java      (also defines the NewTopic bean)
└── src/main/resources/application.yml

ConsumerService/
├── src/main/java/com/ashvanee/ConsumerService/
│   ├── dto/CustomerEvent.java
│   ├── CustomerConsumer.java
│   └── ConsumerServiceApplication.java
└── src/main/resources/application.properties
```

Each service has its own copy of `CustomerEvent`. The two classes only need the same field names and types, because the data travels as JSON.

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class CustomerEvent {
    private Long customerId;
    private String customerName;
    private String action;      // CREATE, UPDATE, DELETE
}
```

## Configuration

### Docker Compose (`ProducerService/docker/docker-compose.yml`)

```yaml
services:
  kafka:
    image: apache/kafka:latest
    container_name: kafka
    ports:
      - "29092:29092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,PLAINTEXT_HOST://:29092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    volumes:
      - kafka-data:/var/lib/kafka/data
    networks:
      - kafka-net

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    ports:
      - "7575:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local-kafka
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      DYNAMIC_CONFIG_ENABLED: 'true'
    networks:
      - kafka-net

networks:
  kafka-net:

volumes:
  kafka-data:
```

The single-broker replication settings (`...REPLICATION_FACTOR: 1`, `MIN_ISR: 1`) are required. Without them Kafka expects three brokers for its internal topics.

### ProducerService (`application.yml`)

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:29092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
```

Topic creation lives in `ProducerServiceApplication`:

```java
@Bean
public NewTopic customerTopic() {
    return TopicBuilder.name("customer-topic")
            .partitions(1)
            .replicas(1)
            .build();
}
```

### ConsumerService (`application.properties`)

```properties
spring.application.name=consumer-service

spring.kafka.bootstrap-servers=localhost:29092

spring.kafka.consumer.group-id=consumer-service-group
spring.kafka.consumer.auto-offset-reset=earliest
spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JacksonJsonDeserializer

spring.kafka.consumer.properties.spring.json.use.type.headers=false
spring.kafka.consumer.properties.spring.json.value.default.type=com.ashvanee.ConsumerService.dto.CustomerEvent
spring.kafka.consumer.properties.spring.json.trusted.packages=*
```

Why these settings matter:

| Setting | Reason |
|---|---|
| `use.type.headers=false` | The producer adds its own Java class name to each message. That class does not exist in ConsumerService, so the header is ignored. |
| `value.default.type` | Tells the deserializer which class to build. It must match the real package, including letter case. |
| `JacksonJsonDeserializer` | Spring Boot 4 uses Jackson 3. The older `JsonDeserializer` needs Jackson 2 and fails with `NoClassDefFoundError`. |
| `auto-offset-reset=earliest` | A new consumer group starts from the oldest message instead of only new ones. |

## Getting started

### Prerequisites

- JDK 25 (or the version your projects use)
- Docker Desktop, running
- IntelliJ IDEA (or any Gradle-capable IDE)

### 1. Start Kafka and Kafka UI

```bash
cd ProducerService/docker
docker compose up -d
```

Wait about 20 to 30 seconds, then open Kafka UI at <http://localhost:7575>. You should see 1 online cluster and 1 broker.

### 2. Start ConsumerService first

Run `ConsumerServiceApplication`. A healthy start ends with:

```text
consumer-service-group: partitions assigned: [customer-topic-0]
```

### 3. Start ProducerService

Run `ProducerServiceApplication`. It listens on <http://localhost:8080> and creates `customer-topic` if it does not exist.

## Testing

Send an event with Postman or the command line.

**Postman:** `POST http://localhost:8080/customers/send`, body type `raw`, format `JSON`:

```json
{
  "customerId": 101,
  "customerName": "Ashvanee",
  "action": "CREATE"
}
```

**PowerShell:**

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8080/customers/send `
  -ContentType "application/json" `
  -Body '{"customerId":101,"customerName":"Ashvanee","action":"CREATE"}'
```

**curl (Linux, macOS, Git Bash):**

```bash
curl -X POST http://localhost:8080/customers/send \
  -H "Content-Type: application/json" \
  -d '{"customerId":101,"customerName":"Ashvanee","action":"CREATE"}'
```

### Expected result

The API responds with `200 OK` and the body `Message Published`.

ProducerService console:

```text
Message sent: CustomerEvent(customerId=101, customerName=Ashvanee, action=CREATE)
```

ConsumerService console:

```text
Received event: CustomerEvent(customerId=101, customerName=Ashvanee, action=CREATE)
Sending welcome notification to Ashvanee
```

You can also open **Topics → customer-topic → Messages** in Kafka UI to see the stored event.

## How it works in detail

### Startup sequence

1. `docker compose up -d` starts the `kafka` and `kafka-ui` containers on the `kafka-net` network.
2. Kafka reads its listener settings and begins accepting connections on 9092 (internal) and 29092 (host).
3. ConsumerService starts. Spring Boot builds the consumer from `application.properties`, the `@KafkaListener` joins `consumer-service-group` and is assigned partition `customer-topic-0`.
4. ProducerService starts. Spring Boot builds the `KafkaTemplate` from `application.yml`, and the `customerTopic()` bean makes sure the topic exists.

### Consumer groups

| Setup | Result |
|---|---|
| Two services with different `group-id` values | Each service receives every event (for example an email service and an SMS service). |
| Two instances of one service with the same `group-id` | Events are split between instances, which is how you scale out. |

To add another notification channel later, create a new service with its own `group-id` (for example `sms-service-group`). It will receive every event independently.

### Message key

The producer uses `customerId` as the key. Kafka sends messages with the same key to the same partition, so events for one customer stay in order if the topic later gets more partitions.

## Troubleshooting

| Problem | Cause and fix |
|---|---|
| Kafka UI shows 0 online clusters | Check `docker logs kafka`. Usually a wrong `KAFKA_ADVERTISED_LISTENERS` value. It must be `PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092`. |
| Console flooded with `NOT_COORDINATOR` and `JoinGroup failed` | Kafka's internal state is stale from an earlier broken config. Run `docker compose down -v`, then `docker compose up -d`. This deletes all topics and messages. |
| ConsumerService fails with `NoClassDefFoundError: com/fasterxml/jackson/databind/JavaType` | Spring Boot 4 uses Jackson 3. Set `value-deserializer` to `JacksonJsonDeserializer` and make sure `spring-boot-starter-jackson` is a dependency. |
| Consumer cannot deserialize messages | Check `use.type.headers=false` and that `value.default.type` matches the real package and letter case. |
| `log`, `getAction()` and similar show red in IntelliJ | Lombok is missing. Add `compileOnly` and `annotationProcessor` for Lombok in `build.gradle`, enable annotation processing, and reload Gradle. |
| Connection warnings on startup | Docker or Kafka is not running yet, or the app uses port `9092` instead of `29092`. |
| `docker compose down` hangs | Docker Desktop is unresponsive. Press `Ctrl+C`, run `docker rm -f kafka kafka-ui`, or restart Docker Desktop. |
| `version is obsolete` warning | Harmless. Remove the `version:` line from `docker-compose.yml`. |
| Old events appear when a new consumer starts | Expected with `auto-offset-reset=earliest` and a new `group-id`. |

To reduce Kafka client log noise, add this to the configuration of either service:

```properties
logging.level.org.apache.kafka=WARN
```

## Next steps

- Replace the log lines in `CustomerConsumer` with real notification code (email with Spring Mail, SMS, or push).
- Add retry and a dead-letter topic for events that fail processing.
- Add more partitions to `customer-topic` and run several consumer instances.
- Add validation on the REST request body.
- Add an SMS or audit service with its own `group-id` to show fan-out.
- Replace `System.out` in the producer with SLF4J logging.
