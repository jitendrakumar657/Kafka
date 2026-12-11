# Lesson 3: Partitions and offsets

> **Partition** = a topic is split into several smaller logs, so it can grow beyond one machine and be read in parallel.
> **Offset** = a record's position number inside its partition: 0, 1, 2, 3...

## Why split a topic at all?

```
  ONE BIG LOG                               SPLIT INTO 3 PARTITIONS
  ───────────                               ───────────────────────
  [ orders: millions of records ]           P0 [■■■■■■]  ──► machine A
     │                                      P1 [■■■■■■]  ──► machine B
     ├─ must fit on ONE machine's disk      P2 [■■■■■■]  ──► machine C
     ├─ ONE machine takes all the writes
     └─ consumers read it ONE at a time     load and storage spread out,
                                            3 consumers can read at once
```

| Partitions give you | Because |
|---|---|
| 📈 **Scale** | Each partition can live on a different machine (lesson 4) |
| ⚡ **Parallel reading** | Different consumers read different partitions at the same time (lesson 8) |
| 🚀 **Throughput** | Writes go to many partitions at once, not one queue |

## Analogy: checkout counters in a supermarket

```
  One counter = one long line, everyone waits.

  3 counters  = 3 shorter lines, served at the same time.
     Counter 0:  👤👤👤      each line keeps its OWN order
     Counter 1:  👤👤        (first come, first served)
     Counter 2:  👤👤👤👤    but nobody knows who in line 1
                             came before who in line 2
```

**Topic** = the supermarket · **Partition** = one counter's line · **Offset** = your place in that line.

## Offsets: position numbers, per partition

```
  Topic: orders  (3 partitions)

               offset:  0    1    2    3    4
  Partition 0        ┌────┬────┬────┬────┬────┐
                     │ A  │ D  │ G  │ J  │ M  │ ◄── next write gets offset 5
                     └────┴────┴────┴────┴────┘
  Partition 1        ┌────┬────┬────┐
                     │ B  │ E  │ H  │          ◄── next write gets offset 3
                     └────┴────┴────┘
  Partition 2        ┌────┬────┬────┬────┐
                     │ C  │ F  │ I  │ K  │     ◄── next write gets offset 4
                     └────┴────┴────┴────┘
```

| Rule | Meaning |
|---|---|
| 🔢 **Starts at 0, goes up by 1** | Kafka assigns it when the record is written, not the producer |
| 📍 **Per partition** | Every partition has its own offset 0, 1, 2... Offset 2 exists in P0, P1 and P2 |
| ♾️ **Never reused** | When old records expire, their offsets are gone for good. The next one keeps counting up |
| 🔒 **Never changes** | A record's offset is fixed forever |

A record's full address is **(topic, partition, offset)**, e.g. `(orders, 1, 2)` = record H.

## Ordering: only inside a partition

```
  ✅ Guaranteed:   P0 →  A then D then G then J then M
  ❌ NOT guaranteed: across partitions. Was B written before D? Kafka won't say.
```

This is why lesson 2 said "ordered, within a partition".

## Which partition does a record go to? The key decides

```
  key "order-1" ──► hash("order-1") % 3 = 1 ──► always Partition 1
  key "order-2" ──► hash("order-2") % 3 = 0 ──► always Partition 0
  no key        ──► Kafka spreads records across partitions for balance
```

```
  Partition 1:  [order-1 created] [order-7 created] [order-1 paid] [order-1 delivered]
                       ▲                                  ▲               ▲
                       └──────── all order-1 records: same partition, in order ✅
```

**Same key → same partition → kept in order.** This is why the key matters (more in lesson 6).

## How consumers use offsets: a bookmark

```
  Partition 0:  [A][D][G][J][M]
                          ▲
           Email service: "I've read up to offset 2, give me 3 next"
           Analytics:  "I'm at offset 0, I'm slower"   ◄── each has its own bookmark
```

The consumer remembers **where it is**, not Kafka deleting what was read. That's how lesson 1's "many readers" and "replay" work: replay = move your bookmark back. Saving bookmarks properly is lesson 9.

## Choosing the number of partitions

- Set when the topic is created, e.g. `--partitions 3`.
- ⬆️ You **can add** partitions later, but then `hash(key) % N` changes, so new records for `order-1` may land in a different partition. Ordering for that key breaks across the change.
- ⬇️ You **can't remove** partitions.
- Rule of thumb: plan for future load up front. More partitions = more parallelism, but each one costs some overhead.

## Example: food-delivery `orders` topic with 3 partitions

| Record | Key | Goes to | Offset |
|---|---|---|---|
| order-901 created | `order-901` | P2 | 0 |
| order-902 created | `order-902` | P0 | 0 |
| order-901 paid | `order-901` | P2 | 1 |
| order-903 created | `order-903` | P2 | 2 |
| order-901 delivered | `order-901` | P2 | 3 |

Order-901's three events sit in P2 at offsets 0, 1, 3, in the right order. Order-903 sharing P2 is fine: a partition holds many keys.

## Common confusions

| Question | Answer |
|---|---|
| Is the offset a global ID across the topic? | No. It's per partition. You need (topic, partition, offset). |
| Is the whole topic in order? | No. Only each partition is. Use the same key to keep related records together. |
| Does one key get its own partition? | No. Many keys share a partition; one key always goes to the same one. |
| Does reading change the offset? | No. Offsets belong to records. The consumer just moves its own bookmark. |
| Do offsets restart after old data is deleted? | No. They keep counting up and are never reused. |

## How to explain it to someone
**Supermarket counters** → a topic is split into partitions to spread load and read in parallel → **offset** = place in line, per partition → **order only within a partition**, so **same key → same partition** keeps related events in order.

## Quiz
1. Why does Kafka split a topic into partitions? Give two reasons.
2. Partition 0 and Partition 2 both have a record at offset 5. Are they the same record? How do you identify a record exactly?
3. You need all events for `order-1` processed in order. What must the producer do, and why does it work?

### My answers
(write here)
