# Lesson 9: Offsets and delivery semantics

> **Commit** = saving the group's bookmark: "next time, start from offset N".
> **When** you commit (before or after processing) decides what a crash does: **lose** records or **repeat** them.
> **Delivery semantics** = the guarantee you end up with: at-most-once, at-least-once, or exactly-once.

## Analogy: a bookmark in a cookbook 📖

```
  You cook recipe 42, then move the bookmark to 43.

  Move the bookmark FIRST, then cook   → fall asleep mid-recipe → wake up at 43
                                          recipe 42 never got cooked ❌ (lost)

  Cook FIRST, then move the bookmark   → fall asleep before moving it → wake up at 42
                                          cook recipe 42 again 🔁 (duplicate)
```

That is the whole lesson. The rest is detail.

## Part 1: the offset numbers a consumer cares about

```
  Partition P0
  offset:  0 ... 97  98  99  100  101  102  103
          ┌────────┬───┬───┬───┬────┬────┬────┐
          │ done   │   │   │   │    │    │    │
          └────────┴───┴───┴───┴────┴────┴────┘
                    ▲           ▲                ▲
              committed     position          log end offset
              offset = 98   (next poll         (next offset the
              (saved         reads from        producer will write)
              bookmark)       here, in memory)

  LAG = log end offset − committed offset = 104 − 98 = 6 records behind
```

| Term | Meaning |
|---|---|
| **Committed offset** | The bookmark saved in Kafka (`__consumer_offsets`). Always "the **next** offset to read" = last processed + 1. |
| **Position** | Where this consumer will read next. Only in memory, lost on crash. |
| **Log end offset** | Where the next new record will go. |
| **Lag** | How far behind the group is. The number to watch in monitoring. |

After a crash or rebalance, the new owner of the partition starts from the **committed** offset, not the position. Anything between the two is read again or skipped.

Committing offset 98 means "everything **before** 98 in this partition is done". You can't mark 99 done while 97 isn't.

## Part 2: how commits happen

| Mode | How | Risk |
|---|---|---|
| **Auto commit** (default, `enable.auto.commit=true`) | The client commits the latest offsets on a timer, every 5 s | The timer has nothing to do with when **you** finish processing. A crash at the wrong moment can repeat records, or (in some clients, including Python's `confluent-kafka`) **skip** records that were handed to you but not yet processed |
| **Manual commit** (`enable.auto.commit=false`) | You call `commit()` yourself, after processing | You control it. The usual choice when records matter. |

## Part 3: the three delivery guarantees

### ① At-most-once: commit first, then process

```
  poll [42] → commit 43 ✅ → process 42 → 💀 crash mid-way
  restart → read from 43 → record 42 never finished ❌ LOST
```

Never repeats, may lose. OK for metrics or logs where losing a few is fine.

### ② At-least-once: process first, then commit ✅ most common

```
  poll [42] → process 42 ✅ (email sent) → 💀 crash before commit
  restart → read from 42 again → process 42 again 🔁 DUPLICATE (2nd email)
```

Never loses, may repeat. The standard choice, **if** your processing can handle duplicates (Part 4).

### ③ Exactly-once: each record's effect happens once

```
  Kafka → Kafka (read a topic, write a result topic):
     Kafka transactions: write the output AND commit the offset
     in ONE transaction → both happen or neither ✅

  Kafka → anything else (email, database, API):
     Kafka can't undo an email. You get exactly-once EFFECT by
     at-least-once + idempotent processing (Part 4)
```

| Guarantee | Order | On crash | Lost? | Duplicates? |
|---|---|---|---|---|
| At-most-once | commit → process | skip | ❌ possible | ✅ never |
| At-least-once | process → commit | repeat | ✅ never | ❌ possible |
| Exactly-once | transaction / idempotent | — | ✅ never | ✅ never |

### Exactly-once inside Kafka, a little more detail

```
  ┌─────────── one Kafka transaction ───────────┐
  │ read orders P0 offset 42                      │
  │ write "invoice-42" to topic invoices          │
  │ commit offset 43 for group "billing"          │
  └──────────────── commit / abort ───────────────┘
  Consumers of "invoices" set isolation.level=read_committed
  → they never see output from an aborted transaction
```

This works because the output **and** the bookmark both live in Kafka. Built on the idempotent producer from lesson 6.

## Part 4: making duplicates harmless (idempotent processing)

At-least-once means "a record **may** come twice". Make the second time do nothing:

| Technique | How | Example |
|---|---|---|
| **Upsert by id** | Write by unique id; a repeat overwrites with the same data | `INSERT ... ON CONFLICT (order_id) DO UPDATE` |
| **Processed-ids table** | Save each record's id with a unique constraint; skip if already there | `processed_events(event_id UNIQUE)` |
| **Offset in the same DB transaction** | Store the result **and** the offset in your database in one transaction; on start, read the offset from the DB | Result and bookmark can't disagree |
| **Idempotency key on external APIs** | Pass a unique key so the other side ignores repeats | Payment gateway `Idempotency-Key: order-42-paid` |

Good event ids come from the producer: put a unique `event_id` in every record's value or headers.

## Part 5: replay and resetting offsets

Because the bookmark is just a number, you can **move it**:

```
  Bug found in analytics yesterday at 10:00. Fix deployed.
  → stop the "analytics" group
  → reset its offsets to "yesterday 10:00"
  → start it again: it re-reads and re-processes from there ✅
```

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group analytics --topic orders \
  --reset-offsets --to-datetime 2026-12-12T10:00:00.000 --execute
```

Other targets: `--to-earliest`, `--to-latest`, `--to-offset 500`, `--shift-by -100`. The group must have **no running consumers** while you reset. This is lesson 1's "replay" made real.

## Example: at-least-once consumer in Python

```python
import json
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "host1:9092,host2:9092",
    "group.id": "email-service",
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["orders"])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        order = json.loads(msg.value())
        if not already_sent(order["event_id"]):
            send_email(order)
            mark_sent(order["event_id"])
        consumer.commit(message=msg, asynchronous=False)
finally:
    consumer.close()
```

1. `enable.auto.commit: False` → we decide when to commit.
2. Process **first**, commit **after** → at-least-once, nothing lost.
3. `already_sent` / `mark_sent` (a DB table with a unique `event_id`) → a repeated record sends no second email.
4. `commit(message=msg)` saves offset `msg.offset() + 1` for that partition.

Committing after **every** record is safe but slower. Real apps often commit every N records or every few seconds; idempotent processing covers the repeats.

## Common confusions

| Question | Answer |
|---|---|
| Does committing offset 50 mean record 50 is processed? | No. It means "start at 50": records **up to 49** are done. |
| Is the offset stored in the consumer? | No. In Kafka, per group and partition (`__consumer_offsets`). The consumer's position is only in memory. |
| Does auto commit give exactly-once? | No. It commits on a timer, unrelated to your processing. |
| Can Kafka make my email exactly-once? | Not by itself. Use at-least-once plus idempotent processing. |
| Does replay need the producer to send again? | No. Just move the group's bookmark back, as long as retention still has the data. |
| What is lag? | How many records the group is behind. Rising lag = consumers can't keep up. |

## How to explain it to someone
**Cookbook bookmark** → commit = saving the bookmark → **commit first** = may lose (at-most-once) → **process first** = may repeat (at-least-once, the usual) → make repeats harmless with unique ids → **exactly-once** = Kafka transactions inside Kafka, idempotency outside → you can move the bookmark to **replay**.

## Quiz
1. A consumer commits offset 43, then crashes while processing record 42. What happens after restart, and which delivery guarantee is this?
2. Your consumer sends SMS messages and uses at-least-once. How do you stop a customer getting the same SMS twice?
3. The committed offset for P0 is 1,000 and the log end offset is 6,000. What is the lag, and what does it tell you?

### My answers
(write here)
