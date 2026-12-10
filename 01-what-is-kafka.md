# Lesson 1: What is Kafka, and why does it exist?

## One-sentence version
Kafka is a fast, durable "archive of events" that sits between systems, so producers can write data once and any number of consumers can read it, at their own pace, without knowing about each other.

## Analogy: a newspaper office with a permanent archive
- Reporters (**producers**) add stories to a numbered archive.
- Readers (**consumers**) read stories whenever they want.
- Reading does not remove a story. It stays until the retention time runs out.
- Reporters never know who reads. Readers never know who wrote.

## The problem: tight coupling
Without Kafka every system talks directly to every other system.

```
Order service ──► Email service
Order service ──► Analytics
Order service ──► Inventory
Payment service ─► Analytics
Payment service ─► Email service
```

5 systems can mean up to 20 connections. If Analytics is slow or down, every service sending to it feels it.

## The fix: decoupling
```
Order service ──┐                      ┌──► Email service
Payment service ┼──►   K A F K A   ───►┼──► Analytics
IoT sensors   ──┘   (the archive)      └──► Inventory
   PRODUCERS                              CONSUMERS
```
Each system only talks to Kafka.

## Unpacking the definition
"Kafka is a fast, scalable, durable, fault-tolerant publish-subscribe messaging system"

| Word | Plain meaning |
|---|---|
| Publish-subscribe | Producers publish messages. Anyone interested subscribes. Producers don't know the subscribers. |
| Messaging system | Carries small chunks of data (e.g. "order #55 created") between programs. |
| Fast | Handles huge volumes (trillions of messages a day at LinkedIn, Netflix). |
| Scalable | More load? Add more machines. |
| Durable | Messages are written to disk, so a restart does not lose them. |
| Fault tolerant | Copies live on several machines, so one machine dying stops nothing. |

## Use cases
- Website activity tracking (every click is a message)
- Log aggregation (many servers, one place)
- IoT sensor streams
- Real-time analytics and stream processing
- Replay and error recovery (fix a buggy consumer, re-read old messages)

## Common confusions
1. **Is it a database?** Not really. It stores data, but its job is moving event streams, not answering "find order 55".
2. **Does reading delete the message?** No. Messages stay until retention expires, and many readers can read the same one.
3. **Is it just RabbitMQ/JMS?** Same family, but built for much higher throughput and for keeping and replaying data.

## How to explain this to someone else
1. Start with the pain: many systems wired directly to each other.
2. Introduce the archive analogy.
3. Say the three differences: reading doesn't delete, many readers, replay.
4. Likely questions: "Why not a database?" (different job), "Why not RabbitMQ?" (throughput, retention, replay).

## Quiz
1. In your own words, what problem does putting Kafka between systems solve?
2. If 3 services all want the same "order created" message, what happens to the message after the first service reads it?
3. Pick two of "fast, scalable, durable, fault tolerant" and explain what they mean.

### My answers
(write here)
