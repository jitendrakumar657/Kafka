# Lesson 8: Consumers and consumer groups

> **Consumer** = the client code in your app that reads records from Kafka.
> **Consumer group** = several copies of the same app sharing the work. Each partition goes to **exactly one** member of the group.
> **Rebalance** = re-dividing the partitions when a member joins, leaves or crashes.

## Consumers pull, Kafka doesn't push

```
  Consumer ──"give me records from P1 after offset 41"──► Broker
  Consumer ◄──────────── [42][43][44] ─────────────────── Broker
  Consumer processes them, then asks again ... (the poll loop)
```

- The consumer **asks** for records (`poll()`); Kafka never pushes.
- So a slow consumer just asks less often. It's never flooded. Records wait safely in Kafka.

## Analogy: restaurant waiters and tables 🍽️

```
  Restaurant = topic        Tables = partitions        Waiter team = consumer group

  Team "Email":   👤 Waiter A → tables 0, 1        each table has ONE waiter from the team
                  👤 Waiter B → table 2            (no two waiters take the same order)

  Team "Analytics": 👤 Waiter X → tables 0, 1, 2   another team serves the SAME tables
                                                   for its own purpose
```

- Inside a team: **share** the tables.
- Different teams: **each** serves every table.
- A waiter goes home sick → the manager hands their tables to the others (**rebalance**).

## Part 1: one group splits the partitions

Every consumer sets a **`group.id`**. Consumers with the same `group.id` are one group.

```
  Topic orders: P0  P1  P2  P3        group.id = "email-service"

  1 consumer          2 consumers          4 consumers          6 consumers
  ┌─────────────┐     ┌────────┐           ┌────┐               ┌────┐
  │ C1: P0 P1   │     │C1: P0 P1│          │C1:P0│              │C1:P0│
  │     P2 P3   │     │C2: P2 P3│          │C2:P1│              │C2:P1│
  └─────────────┘     └────────┘           │C3:P2│              │C3:P2│
  does everything     half each            │C4:P3│              │C4:P3│
                                           └────┘               │C5: 💤 idle│
                                           one each, max speed  │C6: 💤 idle│
                                                                └────┘
```

| Consumers vs partitions | Result |
|---|---|
| Fewer consumers | Some consumers read several partitions |
| Equal | One partition each: the most parallel you can get |
| More consumers | Extras sit **idle** (useful only as standby) |

**Rule: max parallel consumers in one group = number of partitions.**

## Part 2: different groups each get everything

```
                         ┌──► group "email-service"      C1: P0 P1   C2: P2 P3
  Topic orders           │
  P0 P1 P2 P3  ──────────┼──► group "analytics"          C1: P0 P1 P2 P3
                         │
                         └──► group "fraud-check"        C1: P0 P1  C2: P2  C3: P3
```

- Each group reads **every** record, independently, at its own speed.
- Adding a new group doesn't affect the others.
- This is how lesson 1's "many readers of the same message" actually works.

## Part 3: each group keeps its own bookmarks

```
  Bookmarks (committed offsets), stored in the internal topic __consumer_offsets

  group             partition   next offset to read
  email-service     P0          120
  email-service     P1          98
  analytics         P0          40     ◄── slower group, separate bookmark
  analytics         P1          35
```

- The bookmark is per **(group, partition)**, not per consumer.
- When a partition moves to another member, that member **continues from the group's bookmark**. Nothing is skipped.
- How and when the bookmark is saved is lesson 9.

## Part 4: the group coordinator and heartbeats

```
  ┌──── Broker 2 (group coordinator for "email-service") ────┐
  │  members: C1 ❤️  C2 ❤️  C3 ❤️                              │
  │  assignment: C1→P0  C2→P1  C3→P2,P3                       │
  └───────────────────────────────────────────────────────────┘
         ▲ ❤️ heartbeat "I'm alive" every few seconds
```

One broker acts as the **coordinator** for each group: it tracks who's in the group and who owns which partition. A consumer is considered **dead** if:

| Setting | Meaning | Default |
|---|---|---|
| `session.timeout.ms` | No heartbeat for this long → crashed | 45 s |
| `max.poll.interval.ms` | No `poll()` call for this long → stuck (processing too slow) | 5 min |

The second one surprises people: a consumer that's **alive** but takes more than 5 minutes to process one batch gets kicked out.

## Part 5: rebalance, re-dividing the work

```
  BEFORE              C2 crashes 💀           AFTER
  C1: P0, P1          coordinator notices      C1: P0, P1, P2
  C2: P2, P3          → rebalance              C3: P3
  C3: (joining)
```

A rebalance happens when:
1. A consumer **joins** the group (you start another copy)
2. A consumer **leaves** or **crashes**
3. Partitions are **added** to the topic

During a rebalance, the partitions being moved are **paused** briefly. Modern Kafka moves only the partitions that need to move ("cooperative" rebalancing), and Kafka 4.0's new group protocol lets the coordinator handle it with less disruption. Frequent rebalances still slow things down, so avoid consumers that keep crashing or timing out.

## Part 6: where to start when there's no bookmark

A brand-new group has no bookmark yet. `auto.offset.reset` decides where it starts:

| Value | Starts at | Use when |
|---|---|---|
| `latest` (default) | Only new records from now on | You don't care about the past |
| `earliest` | The oldest record still kept | The new service must process existing data too |

(This also applies when the bookmark points to deleted data, the slow-consumer trap from lesson 7.)

## Example: Python consumer

```python
import json
from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "host1:9092,host2:9092,host3:9092",
    "group.id": "email-service",
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["orders"])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("error:", msg.error())
            continue
        order = json.loads(msg.value())
        print(f"P{msg.partition()} offset {msg.offset()} key {msg.key()}: {order}")
        send_email(order)
finally:
    consumer.close()
```

- Run this script **3 times** → 3 members of `email-service`, sharing the partitions.
- Change `group.id` to `analytics` → a separate group that gets **every** record too.
- `close()` tells the coordinator "I'm leaving" → a quick, clean rebalance instead of waiting 45 s.

## Common confusions

| Question | Answer |
|---|---|
| Does Kafka push records to consumers? | No. Consumers pull with `poll()`. |
| Can two consumers in one group read the same partition? | No. One partition → one member of the group. |
| Can one consumer read several partitions? | Yes. |
| More consumers = always faster? | Only up to the number of partitions. Extras are idle. |
| Do two groups slow each other down? | No. Separate bookmarks, separate pace. |
| Is the bookmark stored per consumer? | Per **group + partition**. That's what lets another member take over. |
| Why did my consumer get kicked out though it didn't crash? | Processing took longer than `max.poll.interval.ms`. |

## How to explain it to someone
**Waiters and tables** → consumers **pull** records → same `group.id` = one team that **splits** the partitions → different groups **each** get everything → bookmarks per group per partition → heartbeats detect dead members → **rebalance** hands their partitions to others.

## Quiz
1. A topic has 6 partitions. Group "billing" runs 4 consumers. How might the partitions be split? What if you start 8 consumers?
2. Groups "email" and "analytics" both read `orders`. "analytics" is 2 hours behind. Does this affect "email"? Why?
3. Consumer C2 in a group crashes while it owns P3. Who processes P3 next, and from which offset?

### My answers
(write here)
