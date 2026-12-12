# Lesson 4: Brokers and the cluster

> **Broker** = one Kafka server. It stores partitions on its disk and serves reads and writes for them.
> **Cluster** = several brokers working together as one Kafka.

## Where we are

```
  Lesson 2: topic        orders
  Lesson 3: partitions   P0  P1  P2
  Lesson 4: brokers      WHERE do P0, P1, P2 physically live?  ──► on brokers
```

## Analogy: a chain of warehouses

```
  ┌──────────────┐   ┌──────────────┐   ┌──────────────┐
  │ Warehouse 1  │   │ Warehouse 2  │   │ Warehouse 3  │   ◄── brokers
  │ shelf: P0    │   │ shelf: P1    │   │ shelf: P2    │   ◄── partitions
  └──────────────┘   └──────────────┘   └──────────────┘
  └────────────── the company (cluster) ───────────────┘

  Ask at ANY warehouse's front desk: "where is shelf P2?"
  Every desk has the full directory: "Warehouse 3."
```

| Warehouse chain | Kafka |
|---|---|
| One warehouse | **Broker** |
| A shelf of goods | **Partition** |
| The whole company | **Cluster** |
| Directory at every front desk | **Metadata**: which broker holds which partition |

## A broker

```
  ┌──────────────── BROKER (id = 1) ────────────────┐
  │  💾 stores partitions on its disk                │
  │  ✍️ accepts writes from producers               │
  │  📖 serves reads to consumers                    │
  │  🗺️ knows the cluster map (metadata)             │
  └──────────────────────────────────────────────────┘
```

- A broker is a **Kafka server process**. In production, usually one per machine.
- Each broker has a unique number: its **broker id** (1, 2, 3...).
- One broker holds partitions from **many topics**.

## A cluster: topics spread across brokers

```
            Broker 1            Broker 2            Broker 3
         ┌───────────┐       ┌───────────┐       ┌───────────┐
  orders │ P0        │       │ P1        │       │ P2        │
payments │ P1        │       │ P0        │       │           │
  clicks │ P2        │       │ P0        │       │ P1        │
         └───────────┘       └───────────┘       └───────────┘
```

- A topic's partitions are **spread** across brokers, so the load and storage are shared.
- One partition lives **whole on one broker**. It's never cut in pieces across brokers. (Copies on other brokers come in lesson 5.)
- Typical sizes: **1 broker** for local dev, **3 or more** in production.

## How a client finds the right broker

```
  ① Producer ──"I want to write to orders"──► Broker 2   (any broker: bootstrap server)
  ② Broker 2 ──"orders P0 → B1, P1 → B2, P2 → B3"──► Producer   (metadata)
  ③ Producer ──record with key order-1 (→ P2)──► Broker 3   (talks DIRECTLY to it)
```

| Step | What happens |
|---|---|
| **Bootstrap server** | The address you give the client, e.g. `localhost:9092`. Any broker works. List 2–3 in production in case one is down. |
| **Metadata** | The map of which broker holds which partition. Every broker has a copy. |
| **Direct connection** | After that, the client talks straight to the broker holding the partition. No middleman. |

Consumers do exactly the same to find where to read.

## The controller: the cluster's manager

```
  ┌───────────── CLUSTER ─────────────┐
  │   👑 Controller                    │   decides who handles which partition,
  │      │                             │   notices when a broker dies,
  │      ├──► Broker 1                 │   updates the map (metadata)
  │      ├──► Broker 2                 │
  │      └──► Broker 3                 │
  └────────────────────────────────────┘
```

One part of the cluster acts as the **controller**. It does admin work, not data work. Who plays this role (ZooKeeper or KRaft) is lesson 10.

## What happens when a broker dies?

```
  Broker 1 ✅ P0     Broker 2 ✅ P1     Broker 3 💀 P2

  Records in P0, P1  → still fine
  Records in P2      → can't be written or read until Broker 3 is back
```

With only one copy of each partition, a dead broker takes its partitions offline. The fix is keeping **copies on other brokers**: replication, lesson 5.

## Adding a broker

- New **topics** can use the new broker straight away.
- **Existing partitions don't move by themselves.** An admin runs a **partition reassignment** to move some onto the new broker and balance the load.

## Example: food-delivery app on 3 brokers

| Topic | P0 | P1 | P2 |
|---|---|---|---|
| `orders` | Broker 1 | Broker 2 | Broker 3 |
| `payments` | Broker 2 | Broker 3 | Broker 1 |
| `rider-locations` | Broker 3 | Broker 1 | Broker 2 |

Every broker gets a fair share of every topic. If Broker 2 is overloaded, it's one partition of each topic, not a whole topic.

## Common confusions

| Question | Answer |
|---|---|
| Is a broker a topic? | No. Topic = a named stream (logical). Broker = a server (physical) that stores pieces of many topics. |
| Does one topic live on one broker? | No. Its partitions are spread across brokers. |
| Can one partition be split across brokers? | No. One partition sits whole on one broker; other brokers can only hold **copies** of it (lesson 5). |
| Do I connect to every broker myself? | No. Give one or a few bootstrap addresses; the client learns the rest from the metadata. |
| Is a broker the same as a machine? | Usually one broker per machine, but it's a server process, not the hardware. |

## How to explain it to someone
**Warehouse chain** → broker = one Kafka server holding partitions → cluster = brokers working together → **any broker can tell you where everything is** → if a broker dies its partitions are offline, which is why lesson 5 adds copies.

## Quiz
1. In one line each: what is a broker, and what is a cluster?
2. Your producer is configured with only `broker1:9092`, but the partition it needs lives on Broker 3. How does the record get there?
3. A cluster has 3 brokers, each partition has only one copy, and Broker 2 crashes. What happens to the partitions on Broker 2, and what feature fixes this?

### My answers
(write here)
