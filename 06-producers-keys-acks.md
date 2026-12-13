# Lesson 6: Producers, keys and acks

> **Producer** = the client code in your app that writes records to Kafka.
> **Key** = decides which partition a record goes to.
> **acks** = how many copies must confirm a write before the producer counts it as done.

## What happens when you call `send()`

```
  your app
     │ send(topic="orders", key="order-1", value={...})
     ▼
  ① SERIALIZE     object ──► bytes                          (lesson 2)
     ▼
  ② PARTITIONER   key ──► which partition? → P1             (this lesson)
     ▼
  ③ BATCH         wait a few ms, group records per partition
     │            ┌ P0 batch: [r][r]
     │            ├ P1 batch: [r][r][r]   ◄── order-1 added here
     │            └ P2 batch: [r]
     ▼
  ④ SEND          batch ──► LEADER of P1 (found via metadata, lesson 4)
     ▼
  ⑤ ACK           leader replies "saved" ──► producer marks it done
     │            no reply / error? ──► ⑥ RETRY
```

`send()` is **asynchronous**: it puts the record in the batch and returns at once. You learn the result later through a callback.

## Analogy: sending parcels by courier

| Courier | Kafka producer |
|---|---|
| Write the address label | Pick topic + key |
| Sorting desk decides the route | **Partitioner** picks the partition |
| Van waits to fill before leaving | **Batching** |
| Delivery confirmation | **acks** |
| Re-send if lost | **Retries** |

## Part 1: keys and the partitioner

```
  key = "order-1"  ──► hash("order-1") % 3 = 1 ──► P1   always
  key = "order-2"  ──► hash("order-2") % 3 = 0 ──► P0   always
  key = None       ──► fill a batch for one partition, then move to the next
                       (spreads load evenly, no ordering promise)
```

| You send | Goes to | Use when |
|---|---|---|
| **With a key** | Same partition for the same key, every time | Events about one thing must stay **in order** (order-1 created → paid → delivered) |
| **Without a key** | Spread across partitions | Order doesn't matter, you just want even load (click logs) |
| **Explicit partition** | The partition you name | Rare; you have a special reason |

### Watch out: hot keys

```
  key = "store-BigBazaar"  ──► 90% of all orders ──► P2 ████████████  overloaded 🔥
                                                    P0 █
                                                    P1 █
```

If one key gets most of the traffic, its partition (and its broker) does most of the work. Pick keys that spread out: `order_id` is good, `country` is usually bad.

## Part 2: acks, the delivery confirmation

```
  acks = 0     Producer ──► Leader            no wait, no confirmation
                            "fire and forget"     fastest, may lose data ❌

  acks = 1     Producer ──► Leader ✅         leader saved it
                            ◄── ack              leader dies before followers copy?
                                                 that record is lost ⚠️

  acks = all   Producer ──► Leader ✅ ──► Followers in ISR ✅
                            ◄──────────── ack    every in-sync copy has it
                                                 safest ✅ (default since Kafka 3.0)
```

| acks | Waits for | Speed | Can lose data? | Good for |
|---|---|---|---|---|
| `0` | Nothing | ⚡⚡⚡ | Yes | Metrics where losing a few is fine |
| `1` | Leader only | ⚡⚡ | Yes, if the leader dies right after | Logs, clicks |
| `all` (or `-1`) | All ISR copies | ⚡ | No (with min.insync.replicas, below) | Orders, payments, anything important |

### `acks=all` + `min.insync.replicas`: the safety pair

`acks=all` means "all **ISR** copies". But if the ISR shrinks to just the leader, "all" is only 1 copy. `min.insync.replicas` sets a floor. It's a **topic/broker** setting, not a producer one.

```
  RF = 3, min.insync.replicas = 2, acks = all

  ISR = {B1, B2, B3}  ──► write OK ✅  (3 ≥ 2)
  ISR = {B1, B2}      ──► write OK ✅  (2 ≥ 2)   one broker down, still safe
  ISR = {B1}          ──► write REJECTED ❌  "not enough replicas"
                          (reads still work; Kafka refuses writes it can't protect)
```

**The standard production setup: RF = 3, min.insync.replicas = 2, acks = all.** You can lose one broker and keep writing with no data loss.

## Part 3: retries and duplicates

```
  ① Producer ──order-1 paid──► Leader ✅ saved
  ② Leader's "ack" gets lost on the network ✗
  ③ Producer thinks it failed ──retry──► Leader saves it AGAIN
     P1: [order-1 paid][order-1 paid]   ◄── duplicate ❌
```

**Fix: the idempotent producer**, `enable.idempotence=true`. ⚠️ Default differs by client: **on** in the Java client since Kafka 3.0, but **off** in Python's `confluent-kafka` (librdkafka), so set it yourself in Python.

```
  Producer tags each record: producer id = 7, sequence no. = 42
  Retry arrives with the same (7, 42) ──► leader: "already have it" ──► ack, no duplicate ✅
```

It also keeps records **in order** during retries. "Idempotent" just means "doing it twice has the same effect as doing it once".

## Part 4: batching (speed)

| Setting | Meaning | Effect |
|---|---|---|
| `linger.ms` | How long to wait for more records before sending a batch | A few ms of wait → much bigger batches → far fewer network trips |
| `batch.size` | Max size of one batch (default 16 KB) | Batch is sent when full **or** when linger.ms runs out |
| `compression.type` | `none`, `lz4`, `zstd`, `snappy`, `gzip` | Smaller batches on the network and disk |

Trade-off: a little delay (latency) for a lot more records per second (throughput).

## Example: Python producer for the `orders` topic

```python
import json
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "host1:9092,host2:9092,host3:9092",
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 5,
    "compression.type": "lz4",
})

def on_delivery(err, msg):
    if err:
        print("failed:", err)
    else:
        print(f"saved to {msg.topic()} P{msg.partition()} offset {msg.offset()}")

order = {"order_id": 1, "status": "paid", "amount": 450}
producer.produce(
    "orders",
    key="order-1",
    value=json.dumps(order),
    callback=on_delivery,
)
producer.flush()
```

- `key="order-1"` → every order-1 event lands in the same partition, in order.
- `acks="all"` + idempotence → no loss, no duplicates from retries.
- `flush()` → wait for all batches to be sent and confirmed before the program exits.

## Common confusions

| Question | Answer |
|---|---|
| Does `send()` write to Kafka right away? | No. It adds to a batch and returns; the write happens a moment later. Check the callback. |
| Is `acks=all` "all replicas"? | No. All **in-sync** replicas. That's why `min.insync.replicas` matters. |
| Does a key make the record unique? | No. It only picks the partition (lesson 2). |
| Does `acks=all` make reading slower? | No. It only affects how long the producer waits on writes. |
| Does idempotence stop all duplicates? | It stops duplicates from **producer retries**. Duplicates from your app sending twice, or from consumers, are other problems (lesson 9). |

## How to explain it to someone
**Courier parcels** → producer serializes, picks a partition by **key**, **batches**, sends to the **leader** → **acks** = how much confirmation you wait for (0 / 1 / all) → `acks=all` + `min.insync.replicas=2` + RF 3 = safe → **idempotence** stops retry duplicates.

## Quiz
1. You send `order-1 created` and `order-1 paid` with no key. Could a consumer see "paid" before "created"? Why? What would you change?
2. RF = 3, `min.insync.replicas = 2`, `acks = all`. Two brokers die. What happens to new writes, and why does Kafka do that?
3. Your payment service uses `acks = 1`. The leader saves a payment, acks it, and crashes before the followers copy it. What happened to that payment, and which setting would have prevented it?

### My answers
(write here)
