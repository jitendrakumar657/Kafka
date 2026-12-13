# Lesson 12: Recap, and Kafka vs Celery vs Redis

> Part 1 ties lessons 1–11 into one picture: the life of a record.
> Part 2 answers "when do I use Kafka, and when Celery or Redis?"
> Part 3 finds the lessons in rdash's own code.
> Part 4 plans the demo project.

---

# Part 1: the whole of Kafka on one page

```
                              ┌──────────────────── KAFKA CLUSTER ─────────────────────┐
                              │  KRaft controllers (C1 👑, C2, C3): cluster facts,      │
                              │  leader election, by majority vote          (lesson 10) │
                              │                                                          │
  PRODUCER (lesson 6)         │   Topic "orders" (lesson 2)                              │
  ① serialize → bytes         │   ┌─ P0: 👑 B1  followers B2 B3   ISR {1,2,3}            │
  ② key → hash → partition ───┼──►├─ P1: 👑 B2  followers B3 B1   ISR {2,3}   (lesson 5) │
  ③ batch                     │   └─ P2: 👑 B3  followers B1 B2   ISR {3,1,2}            │
  ④ send to leader            │        each partition = append-only log, offsets 0,1,2…  │
  ⑤ acks=all, min.insync=2    │        (lesson 3), stored in segments, cleaned by        │
  ⑥ retry (idempotent)        │        retention or compaction            (lesson 7)    │
                              └─────────────────────────────┬────────────────────────────┘
                                                            │ consumers PULL (lesson 8)
                        ┌───────────────────────────────────┼──────────────────────┐
                        ▼                                   ▼                      ▼
              group "email" (lesson 8)            group "analytics"        group "fraud"
              C1: P0 P1   C2: P2                  C1: P0 P1 P2             ...
              bookmarks per (group, partition), commit AFTER processing,
              at-least-once + idempotent handling                (lesson 9)
```

## The life of one record, in 10 steps

| # | What happens | Lesson |
|---|---|---|
| 1 | App calls `produce("orders", key="order-1", value={...})` | 6 |
| 2 | Producer serializes key and value to bytes | 2 |
| 3 | `hash("order-1") % 3` → P1; same key always → same partition → stays in order | 3, 6 |
| 4 | Record waits a few ms in P1's batch, then goes to **P1's leader**, found via metadata from any broker | 4, 6 |
| 5 | Leader appends it at the next offset; followers in the ISR fetch a copy | 3, 5 |
| 6 | With `acks=all` and `min.insync.replicas=2`, the leader acks once enough copies have it | 5, 6 |
| 7 | Every consumer group reads it independently; inside a group, P1 belongs to one member | 8 |
| 8 | That member processes it, then commits offset + 1 as the group's bookmark | 9 |
| 9 | If the leader's broker dies, a KRaft controller promotes an ISR follower; nothing lost | 5, 10 |
| 10 | After 7 days (delete) or when a newer `order-1` record exists (compact), it's cleaned up | 7 |

**If you can tell this story, you can teach Kafka.**

## The 12 one-liners

| # | Lesson | One line |
|---|---|---|
| 1 | Why Kafka | An archive of events between systems: reading doesn't delete, many readers, replay |
| 2 | Records & topics | Record = key, value, timestamp, headers (bytes). Topic = named, append-only log. Never edit, add a new record |
| 3 | Partitions & offsets | A topic split into logs for scale and parallelism. Offset = position, per partition. Order only within a partition |
| 4 | Brokers & cluster | Broker = Kafka server holding many partitions. Any broker gives clients the full map |
| 5 | Replication | RF copies per partition: 1 leader, followers. ISR = caught-up copies. Leader dies → ISR member takes over |
| 6 | Producers | Key picks the partition. `acks=all` + `min.insync.replicas` = safe. Idempotence stops retry duplicates |
| 7 | Retention & compaction | Events → delete after N days. State → keep latest per key. Null value = tombstone |
| 8 | Consumer groups | Same group = split partitions. Different groups = each get everything. Max parallelism = partitions |
| 9 | Delivery semantics | Process then commit = at-least-once. Make repeats harmless. Exactly-once via transactions inside Kafka |
| 10 | KRaft | Kafka manages its own metadata with a Raft majority of controllers. ZooKeeper removed in 4.0 |
| 11 | CLI | `--bootstrap-server` everywhere: topics, console producer/consumer, consumer-groups, configs |
| 12 | Choosing | Kafka for event streams many systems read; Celery for jobs to run once; Redis for fast in-memory data |

---

# Part 2: Kafka vs Celery vs Redis (and RabbitMQ)

## They answer different questions

```
  CELERY   "Please DO this job."            → one worker runs it, then it's gone
           send_welcome_email(user_id=7)       (a command)

  KAFKA    "This HAPPENED."                  → kept; every interested system reads it
           OrderPaid(order_id=1)               (an event / fact)

  REDIS    "Remember this, FAST."            → in-memory key-value data
           cache, counters, locks, sessions    (state, not a message log)
```

## Analogy 🏢

| Tool | Office analogy |
|---|---|
| **Celery** | A **to-do tray**: a manager drops a task card in, one worker takes it and does it, the card is thrown away |
| **Kafka** | The **company newspaper archive**: news is published once, every department reads it at its own pace, and back issues are kept |
| **Redis** | A **whiteboard**: super fast to read and write, but small and easy to wipe |

## Side by side

| | **Kafka** | **Celery** (with Redis/RabbitMQ as broker) | **Redis Pub/Sub** | **Redis Streams** | **RabbitMQ** |
|---|---|---|---|---|---|
| What it is | Distributed event log | Python task framework | In-memory broadcast | In-memory append-only log | Message broker (queues) |
| Message means | Something happened | Run this function | Broadcast now | Something happened | A message to route |
| After it's read | **Stays** (until retention) | Removed once done | Gone instantly | Stays until trimmed | Removed once acked |
| Many independent readers | ✅ consumer groups | ❌ one worker per task | ✅ but only those online | ✅ consumer groups | Via fanout exchanges |
| Replay old messages | ✅ move the bookmark | ❌ | ❌ | ✅ limited by memory | ❌ (✅ with RabbitMQ Streams) |
| Subscriber offline | Catches up later | Task waits in queue | **Misses it** | Catches up later | Waits in queue |
| Ordering | Per partition (per key) | No real guarantee | Per channel, live only | Per stream | Per queue |
| Scale | Millions/sec, TBs on disk | Thousands/sec typical | Fast, no storage | Limited by RAM | Tens of thousands/sec |
| Built-in retries, scheduling, results | ❌ you build it | ✅ retries, countdown, beat, results | ❌ | ❌ | Partly |
| Best for | Event streams, many consumers, audit, replay, CDC, analytics | Background jobs: emails, PDFs, imports | Live notifications to online clients | Small-scale event streams if you already run Redis | Task queues with complex routing |

## Picking one: ask these questions

```
  Is it a JOB to run once (send email, build PDF, retry on failure)?
     └── yes → CELERY

  Is it a FACT that several systems need, now or later, maybe replayed?
     └── yes → KAFKA

  Do you just need FAST shared memory (cache, rate limit, lock, session)?
     └── yes → REDIS

  Live broadcast where missing a message while offline is fine?
     └── yes → REDIS PUB/SUB
```

## Real examples

| Need | Use | Why |
|---|---|---|
| Send a welcome email after signup | Celery | One job, run once, retry if SMTP fails |
| "Order paid" must reach billing, notifications, analytics, inventory | Kafka | One fact, many readers, each at its own pace |
| Re-run analytics for last week after fixing a bug | Kafka | Replay by resetting offsets |
| Generate a big Excel export in the background | Celery | A job with a result |
| Cache a user's permissions for 5 minutes | Redis | Fast in-memory data |
| Stream every DB change to a search index and a data warehouse | Kafka (CDC) | Ordered, durable stream, several consumers |
| Rate-limit API calls per user | Redis | Atomic counters with expiry |

## They work together

```
  Django API ──► Kafka "orders.paid" ──┬──► Analytics consumer
                                       ├──► Search-index consumer
                                       └──► Notifications consumer ──► Celery task
                                                                       send_sms(order_id)
                                                                       (retries, rate limits)
```

Kafka carries the **fact** to everyone; Celery runs the **job** that one reader decides to do; Redis is often Celery's broker and the cache.

## A trap: the dual-write problem

```
  with transaction.atomic():
      order.status = "paid"; order.save()     ① DB write (not committed yet)
      kafka.produce("orders.paid", ...)       ② event sent NOW
  # ③ transaction rolls back → DB says "not paid", Kafka says "paid" ❌
```

Writing to a database **and** Kafka are two separate systems; one can succeed while the other fails. Fixes:

| Fix | How |
|---|---|
| **Publish after commit** | `transaction.on_commit(lambda: publish(...))`. Simple, but a crash right after commit can still lose the event |
| **Outbox pattern** | In the **same** DB transaction, insert the event into an `outbox` table. A separate process reads the outbox and publishes to Kafka |
| **CDC** | A reader follows the database's change log (Postgres WAL) and turns committed changes into events. Only committed data ever becomes an event |

---

# Part 3: Kafka inside rdash

rdash already uses Kafka. `integrations/data/kafka/` publishes integration events with Python's `confluent-kafka`. Spot the lessons:

```python
value = json.dumps(payload.model_dump(), default=_serialize_value).encode("utf-8")   # lesson 2: serialize → bytes
key = str(payload.actor_org_id).encode("utf-8")                                    # lesson 3/6: key picks partition
self._producer.produce(self._topic, value=value, key=key, on_delivery=...)          # lesson 6: async send + callback
self._producer.flush()                                                              # lesson 6: wait for the ack
```

| What you see | What it means |
|---|---|
| Key = the organization id | All of one org's events land in one partition, **in order**. A very busy org could become a **hot key** (lesson 6) |
| `flush()` after every single record | Waits for each ack before returning: simple and safe, but skips the speed of batching (lesson 6) |
| No `acks` / `enable.idempotence` set | Uses `confluent-kafka` defaults: `acks=all`, but **idempotence off** (lesson 6) |
| Endpoint parsed from an `Endpoint=sb://...` string, port 9093, SASL | It talks to **Azure Event Hubs**, a cloud service that speaks the Kafka protocol. Your code is a normal Kafka producer |

And `event_log` (see `event_log/CLAUDE.md`) is a **CDC** pipeline: it reads Postgres's WAL, turns committed row changes into events, and keeps a "last committed LSN" bookmark saved in the same DB transaction as the events (lesson 9's "offset in the same transaction"), with stable event ids so replays don't duplicate. It doesn't use Kafka, but it's built on exactly the ideas you learned.

---

# Part 4: the demo project plan

**"Food-delivery event platform"**: a small system that shows off every lesson, built in Python on the 3-broker cluster from lesson 11.

```
                     ┌──────────────── Kafka (3 brokers, KRaft) ────────────────┐
  order-api ─────────►  orders        (6 partitions, RF 3, key = order_id)       │
  (FastAPI producer)  │                                                           │
                      │  payments      (RF 3)   ◄─── payment-service              │
                      │                              reads orders, writes payments│
                      │                              (exactly-once transaction)   │
                      │  order-status  (compacted, key = order_id)                │
                      │  orders.dlq    (dead-letter: records that keep failing)   │
                      └───────────────────────────────────────────────────────────┘
        consumers:
        notification-service × 2   (one group splits partitions, idempotent: no double SMS)
        analytics-dashboard        (own group, live counts, can replay from yesterday)
        status-view                (rebuilds current status of every order from the compacted topic)
```

| Feature | Shows lesson |
|---|---|
| Orders keyed by `order_id`; created → paid → delivered always in order | 3, 6 |
| `acks=all`, idempotent producer, `min.insync.replicas=2` | 5, 6 |
| Run 2 notification consumers, kill one, watch the rebalance | 8 |
| Manual commit + processed-ids table: no duplicate SMS after a crash | 9 |
| Payment service reads → writes → commits in one Kafka transaction | 9 |
| Compacted `order-status`, cancelled orders as tombstones | 7 |
| Analytics replays yesterday with a reset | 9, 11 |
| Kill a broker during load: no lost orders, a new leader appears | 4, 5 |
| Dead-letter topic for poison messages | real-world pattern |
| Live terminal/web dashboard: lag, partition leaders, throughput | everything |

Build order (one step at a time): ① project skeleton + compose ② producer API ③ notification group ④ payments with transactions ⑤ compacted status view ⑥ analytics + replay ⑦ failure demos ⑧ dashboard + README for presenting it.

---

## Quiz
1. Pick Kafka, Celery or Redis, and say why: (a) resize every uploaded photo once; (b) "invoice approved" must reach accounting, notifications and an audit store; (c) count API calls per user per minute.
2. What is the dual-write problem, and name one fix.
3. Tell the life of a record from `produce()` to the consumer's commit in 6 short steps, without looking.

### My answers
(write here)
