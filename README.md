# Kafka parallel consumption demo (Spring Boot)

This project shows how **multiple partitions** plus **listener concurrency** produce **parallel processing**, while **ordering still holds per partition**.

## Concepts (quick read)

| Idea | What it means here |
|------|---------------------|
| **Partition** | One ordered log inside a topic. Messages append with increasing **offsets** within that partition only. |
| **Key** | Often used so the broker hashes the key to a partition (same key → same partition). This demo also sets the **partition index explicitly** so M1–M9 always round-robin across partitions 0, 1, and 2. |
| **Parallel consumption** | Your consumer group assigns **different partitions** to different threads. With **3 partitions** and **concurrency = 3**, up to three messages can be processed at once. |
| **Partition-level ordering** | Kafka guarantees order **inside each partition**, not across the whole topic. You may see M3, M1, M2 in logs—that is normal when different threads finish at different times. |

**Why parallelism only shows up with multiple partitions:** one partition can be consumed by one consumer in the group at a time. If all messages went to partition 0, you would have at most one active thread for that partition—no matter how high you set concurrency. This demo **forces traffic into all three partitions** so three threads can work in parallel.

---

## What you will see

- **Producer:** nine sends `M1` … `M9`, logs like `Produced: M1 to partition 0` (partitions cycle 0 → 1 → 2).
- **Consumer:** three listener threads (`concurrency = 3`), each line:  
  `[ThreadName] | Partition-X | Offset-Y | Message-Z`  
  plus a **1 second** delay per message so overlap in time is obvious.

---

## Prerequisites

- Java 21+
- Maven 3.9+ (or `./mvnw`)
- Kafka reachable at **localhost:9092** (Docker or Homebrew below)

---

## 1. Start Kafka locally

### Option A — Docker (ZooKeeper + Kafka)

This repo includes `docker-compose.yml`. From the project root:

```bash
docker compose up -d
```

### Option B — Homebrew (no Docker)

```bash
brew install kafka
brew services start kafka
```

Use `$(brew --prefix)/etc/kafka/server.properties` if you need the config path. Broker defaults to **localhost:9092**.

---

## 2. Create the topic (3 partitions, replication 1)

On startup, Spring registers a `NewTopic` bean (`KafkaTopicConfig`) so **`demo-topic` is usually created automatically** when the broker is up. If your broker disables admin-based creation or you prefer to manage topics yourself, create it manually:

**Docker:**

```bash
docker compose exec kafka kafka-topics \
  --create --if-not-exists \
  --topic demo-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

**Homebrew (run on your Mac):**

```bash
kafka-topics --create --if-not-exists \
  --topic demo-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

Describe:

```bash
kafka-topics --describe --topic demo-topic --bootstrap-server localhost:9092
```

You should see **partitions 0, 1, 2**.

### Error: `Topic demo-topic not present in metadata`

That means the client cannot see the topic—almost always because **Kafka is not running** or **nothing is listening on `localhost:9092`**. Fix:

1. Confirm the broker: `kafka-broker-api-versions --bootstrap-server localhost:9092` (or start Docker / `brew services start kafka`).
2. Create the topic with the commands above if auto-creation did not run.

---

## 3. Run the Spring Boot application

```bash
./mvnw spring-boot:run
```

(On Windows: `mvnw.cmd spring-boot:run`.)

Configuration: `src/main/resources/application.yml` (`bootstrap-servers`, `group-id`, `auto-offset-reset`, `listener.concurrency`).

**IntelliJ tip:** run **Maven → Lifecycle → compile** first so `application.yml` is copied to `target/classes`, or delegate the IDE build to Maven.

---

## 4. Trigger the producer

Browser or curl:

```text
http://localhost:8080/send
```

```bash
curl http://localhost:8080/send
```

Watch the console: producer lines, then consumer lines. With **3 partitions** and **~1 s** work per message, end-to-end time is closer to **three “waves”** than nine sequential seconds—evidence of parallel work.

---

## Configuration summary

| Setting | Value |
|--------|--------|
| Topic | `demo-topic` |
| Partitions | 3 |
| Replication | 1 |
| `spring.kafka.bootstrap-servers` | `localhost:9092` |
| `spring.kafka.consumer.group-id` | `demo-group` |
| `spring.kafka.consumer.auto-offset-reset` | `earliest` |
| `spring.kafka.listener.concurrency` | `3` |
| `@KafkaListener(concurrency = "3")` | 3 threads |

---

## Stop Docker Kafka

```bash
docker compose down
```

---

## Tests (embedded Kafka, no broker required)

```bash
./mvnw test
```

Uses `@EmbeddedKafka` with three partitions and topic `demo-topic`.
