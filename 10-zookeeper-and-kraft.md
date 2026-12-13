# Lesson 10: ZooKeeper and KRaft

> Every Kafka cluster needs a **manager** that keeps the cluster's facts: which brokers are alive, which topics exist, who leads each partition, who's in each ISR.
> **ZooKeeper** (old way) = a separate system did that job.
> **KRaft** (today) = Kafka does it itself, with a small group of **controllers** that agree using the **Raft** method.
> ⚠️ **Kafka 4.0 (March 2025) removed ZooKeeper completely.** Older notes, tutorials and `--zookeeper` commands are outdated.

## What is "cluster metadata"?

```
  ┌──────────────── CLUSTER METADATA (the cluster's facts) ────────────────┐
  │ brokers alive:     B1 ✅  B2 ✅  B3 💀                                   │
  │ topics:            orders (3 partitions, RF 3), payments (2, RF 3)      │
  │ leaders:           orders P0 → B1, P1 → B2, P2 → B1                     │
  │ ISR:               orders P0 = {B1, B2}                                  │
  │ configs, ACLs:     orders retention 7 days, who may write to payments    │
  └──────────────────────────────────────────────────────────────────────────┘
```

Lessons 4 and 5 said "the **controller** notices a dead broker and picks a new leader". This lesson is about **where these facts live** and **who the controller is**.

## Analogy: a company's HR records 🏢

| | Old way (ZooKeeper) | New way (KRaft) |
|---|---|---|
| Who keeps the employee records? | An **outside agency** in another building | An **in-house HR team** of 3 |
| To change a record | Phone the agency, wait, then tell every office | The HR head writes it in **the HR ledger**; offices read the ledger |
| If the HR head leaves | New head has to fetch all records from the agency first (slow) | Another HR member already has a full copy, takes over at once |
| Systems to run | Your company **and** the agency | Just your company |

## Part 1: the old way, ZooKeeper (before Kafka 4.0)

```
  ┌──── ZooKeeper ensemble (separate system) ────┐
  │   ZK1      ZK2      ZK3                       │   stores all metadata
  └───────────────▲───────────────────────────────┘
                  │ read / write metadata, elect controller
  ┌───────────────┴───────── Kafka cluster ───────────────┐
  │   B1 👑 (controller)        B2              B3          │
  │      └── pushes updates ──►  B2, B3                     │
  └──────────────────────────────────────────────────────────┘
```

- **ZooKeeper** = a separate Apache project for storing small shared facts and electing a leader.
- Kafka stored its metadata in ZooKeeper. One broker won an election through ZooKeeper and became the **controller**.

**Problems:**

| Problem | Why it hurt |
|---|---|
| 🧩 Two systems | Two things to install, secure, monitor, upgrade, and debug |
| 🐢 Slow failover | A new controller had to **load all metadata from ZooKeeper** first. With many partitions, minutes |
| 📉 Partition limit | Practical ceiling around 200,000 partitions per cluster |
| 🔀 Facts in two places | ZooKeeper and the brokers could briefly disagree |

## Part 2: the new way, KRaft (Kafka Raft)

```
  ┌──────── Controller quorum (Kafka nodes, role = controller) ────────┐
  │   C1 👑 active        C2 (standby)        C3 (standby)              │
  │      │  writes every change to the metadata log                     │
  │      └──► __cluster_metadata:  [B3 died][P1 leader→B1][new topic]...│
  │           copied to C2, C3 (they always have the full log)          │
  └──────────────────────────────┬───────────────────────────────────────┘
                                 │ brokers fetch the metadata log
                   ┌─────────────┼─────────────┐
                   ▼             ▼             ▼
                   B1            B2            B3      (role = broker)
```

| Idea | Meaning |
|---|---|
| **Controller nodes** | A few Kafka nodes (usually 3) whose job is managing metadata, not storing your topics |
| **Active controller** 👑 | One of them makes all decisions at a time; the others are hot standbys |
| **Metadata log** | Every change is a record appended to an internal log, `__cluster_metadata`. Metadata is just another Kafka log! |
| **Brokers** | Follow the metadata log, like followers in lesson 5, so they always know the latest facts |
| **Fast failover** | Standby controllers already have the whole log, so a new one takes over in about a second |

Result: **one system**, failover in seconds, **millions** of partitions possible.

## Part 3: Raft and the quorum (majority vote)

**Raft** is a well-known method for a small group of machines to agree on one ordered log, even if some fail.

```
  ① Leader election: controllers vote. Whoever gets a MAJORITY becomes active controller.
  ② A change ("B3 died") counts as decided only when a MAJORITY has written it.

  3 controllers: majority = 2 → survives 1 failure
  5 controllers: majority = 3 → survives 2 failures
```

| Controllers | Majority needed | Failures survived |
|---|---|---|
| 1 | 1 | 0 (dev only) |
| 3 | 2 | **1** (common) |
| 4 | 3 | 1 (no better than 3!) |
| 5 | 3 | **2** |

That's why the count is **odd**: an even number adds a machine without adding safety.

**Why majority?** If the network splits the controllers into two sides, only the side with a majority can make decisions. Two "active controllers" can never both win, so the cluster never gets two conflicting versions of the truth ("split brain").

This should feel familiar: it's the same idea as lesson 5's leader + followers + "committed once enough copies have it".

## Part 4: node roles

Each Kafka node gets `process.roles`:

```
  process.roles=controller          → manages metadata only
  process.roles=broker              → stores topics, serves clients only
  process.roles=broker,controller   → both ("combined mode")
```

| Setup | Use |
|---|---|
| **Combined**: 1 node, both roles | Local dev, learning (lesson 11) |
| **Separate**: 3 controllers + N brokers | Production: controllers aren't slowed down by heavy data traffic |

## Part 5: what changed for you

| Old (ZooKeeper era) | Now (KRaft, Kafka 4.x) |
|---|---|
| Start ZooKeeper, then Kafka | Format storage once, then start Kafka |
| `--zookeeper localhost:2181` in CLI tools | `--bootstrap-server localhost:9092` |
| `zookeeper.connect=...` in config | `process.roles`, `node.id`, controller quorum settings |
| Port 2181 | No ZooKeeper port |

Clients (producers, consumers) **never talked to ZooKeeper** in modern versions, so your app code is the same either way. The change is for whoever runs the cluster.

**Timeline:** KRaft production-ready in **3.3** (2022) → ZooKeeper deprecated in **3.5** → **3.9** last version with ZooKeeper → **4.0** (2025) ZooKeeper removed. Old clusters migrate through 3.x first.

## Example: what happens when a broker dies, in KRaft

```
  ① B3 stops sending heartbeats to the active controller C1
  ② C1 decides: "B3 fenced; P2 leader B3 → B1; ISR shrinks"
  ③ C1 appends these to __cluster_metadata; C2 confirms → majority (2 of 3) ✅
  ④ Brokers B1, B2 fetch the new records → B1 starts acting as P2's leader
  ⑤ Clients refresh metadata from any broker → write to B1 (lesson 5)
```

If **C1** dies instead: C2 and C3 vote, one becomes active in about a second, with the full log already on disk.

## Common confusions

| Question | Answer |
|---|---|
| Do I need ZooKeeper to run Kafka? | No. Not since KRaft, and Kafka 4.0 can't use it at all. |
| Is the controller a broker? | In KRaft it's a **controller node**. In dev, one node can be both. |
| Does my producer/consumer code change? | No. Clients use `bootstrap.servers` either way. |
| Is KRaft a separate product? | No. It's built into Kafka. "KRaft" = Kafka + Raft. |
| Why 3 controllers, not 2? | 2 needs both alive for a majority, so it survives 0 failures. 3 survives 1. |
| Do controllers store my topics? | No (in separate mode). They store the metadata log only. |

## How to explain it to someone
Kafka needs a manager for the cluster's facts → **old**: an outside system, ZooKeeper, two systems and slow failover → **new**: KRaft, a few Kafka controller nodes keep the facts in a Kafka log and agree by **majority vote** → standbys have a full copy, so failover is fast → **Kafka 4.0 removed ZooKeeper**; use `--bootstrap-server`.

## Quiz
1. What does the controller do, and where does it keep the cluster's facts in KRaft?
2. Why do teams run 3 or 5 controllers and not 2 or 4?
3. Name two problems with ZooKeeper that KRaft fixed.

### My answers
(write here)
