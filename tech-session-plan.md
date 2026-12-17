# Kafka tech session: the complete plan

> A 60-minute session that takes a dev team from "never used Kafka" to "I know when to use it and how it works".
> Built from lessons 1–12 in this folder. Every section says **what to show, what to say, and how long**.

---

## 1. The big picture

```
  HOOK            WHAT            HOW IT WORKS                     PROVE IT        WHEN TO USE      CLOSE
  (why care)      (one idea)      (building blocks)                (live demo)     (vs Celery/Redis)
  ───────────     ──────────      ────────────────────────────     ───────────     ──────────────   ─────
  5 min           7 min           28 min                           10 min          5 min            5 min
  pain story      archive         record → topic → partition →     keys, groups,   decision tree    recap +
                  + 3 diffs       broker → replication →           kill a broker   + rdash today    Q&A
                                  producer → consumer group
```

**The one sentence everyone should leave with:**
> *Kafka is a durable, replayable log of events that sits between systems: producers write once, any number of consumers read at their own pace, and nobody needs to know about anybody else.*

## 2. Before you plan anything: 3 decisions

| Decision | Recommendation |
|---|---|
| **Audience** | Backend devs who know Django/Celery/Redis but not Kafka. Pitch every idea against what they already use. |
| **Goal** | Understanding + judgement (when to use it), not admin skills. Skip deep internals. |
| **Running example** | Use **one** example from start to end. Here: an **order** (`created → paid → delivered`). For an rdash audience, swap in something they know, e.g. "**purchase order approved**" that notifications, inventory, analytics and integrations all care about. |

## 3. Teaching principles for the whole session

1. **Why before what.** Show the pain before the tool.
2. **One analogy per idea**, reused: newspaper archive (Kafka), supermarket counters (partitions), head chef & trainees (replication), waiters & tables (consumer groups), cookbook bookmark (offsets).
3. **One running example.** Every diagram uses the same order.
4. **Draw, don't read.** Diagrams over bullet points. Build each diagram up step by step.
5. **Connect to what they know.** "This is like a Celery queue, except…" Done right, the comparison does half the teaching.
6. **Ask, don't just tell.** 3–4 quick questions to the room (marked 🙋 below).

---

## 4. The session, minute by minute

### 0:00–0:05 · Hook: the pain (2 slides)

**Slide 1: Title.** "Kafka: from zero to 'I get it' in 60 minutes".

**Slide 2: The tangle.**
```
  Order service ──► Email
  Order service ──► Analytics   ◄── slow? down?
  Order service ──► Inventory
  Payment svc ───► Analytics
  Payment svc ───► Email
  5 systems → up to 20 point-to-point connections
```
**Say:** "Every time an order is paid, four teams want to know. Today the order service calls each of them. When Analytics is slow, checkout is slow. When a fifth team wants the data, we change the order service again."

🙋 **Ask:** "Who here has added 'one more call' to an existing flow because another team needed the data?"

### 0:05–0:12 · What Kafka is (3 slides)

**Slide 3: The fix.**
```
  Producers ──► ╔═════════╗ ──► Email
                ║  KAFKA  ║ ──► Analytics
                ╚═════════╝ ──► Inventory
```
**Say:** "Everyone talks only to Kafka. The order service writes 'order paid' once. Whoever cares reads it."

**Slide 4: Analogy, the newspaper archive.** Reporters (producers) file stories; readers (consumers) read whenever they like; reading doesn't remove the story; reporters don't know the readers.

**Slide 5: Three differences from a normal queue** (the most important slide of the intro):

| | Normal queue (Celery's broker) | Kafka |
|---|---|---|
| Reading deletes the message | Yes | **No** |
| Many readers get the same message | No | **Yes** |
| Replay old messages | No | **Yes** |

🙋 **Ask:** "So is Kafka a database?" → *No: it stores events, but its job is moving streams between systems, not answering `find order 55`.*

### 0:12–0:40 · How it works (the core, ~12 slides)

Build **one** diagram that grows as you go. Each block takes 3–5 minutes.

**Slide 6: Record (2 min).**
```
  🔑 key        "order-1"
  📦 value      {"order_id":1,"status":"paid","amount":450}
  🕒 timestamp  2026-12-11T10:15Z
  🏷️ headers    source=checkout
```
**Say:** "Kafka only sees bytes. Producer and consumer agree on the format. Records are never edited: a change is a **new** record with the same key."

**Slide 7: Topic (2 min).** A named, append-only log: `orders`, `payments`. New records only at the end; read in order; kept for a retention period (default 7 days), whether read or not.

**Slide 8: Partitions & offsets (4 min).** Supermarket counters.
```
  P0  [0][1][2][3]
  P1  [0][1][2]        offset = position, per partition
  P2  [0][1][2][3][4]
```
**Say:** "One log on one machine doesn't scale, so a topic is split into partitions. Order is guaranteed only **inside** a partition."

**Slide 9: Keys keep order (3 min).**
```
  hash("order-1") % 3 = 1 → always P1
  P1: [order-1 created][order-1 paid][order-1 delivered]  ✅
```
🙋 **Ask:** "If I send `created` and `paid` with **no key**, can a consumer see `paid` first?" → *Yes: they may go to different partitions.*

**Slide 10: Brokers & cluster (3 min).** Warehouse chain. A broker is one Kafka server holding many partitions of many topics. Clients connect to any broker, get the map, then talk directly to the right one.

**Slide 11: Replication (4 min).** Head chef & trainees.
```
          Broker 1    Broker 2    Broker 3
  P0      👑 leader   follower    follower
  P1      follower    👑 leader   follower
```
**Say:** "Each partition has copies on different brokers. The leader takes reads and writes; followers copy. **ISR** = the copies that are caught up. If the leader dies, an ISR copy takes over: nothing lost."

**Slide 12: Producer safety (3 min).**
```
  acks=0    don't wait         fast, may lose
  acks=1    leader saved it    lost if leader dies before copying
  acks=all  all ISR copies     safe
```
**Say:** "The standard setup: 3 copies, `acks=all`, `min.insync.replicas=2`. Lose one broker and keep writing; lose two and Kafka **refuses** writes instead of losing them."

**Slide 13: Consumer groups (4 min).** Waiters & tables.
```
  orders: P0 P1 P2 P3
  group "email":      C1 → P0 P1    C2 → P2 P3     (split the work)
  group "analytics":  C1 → P0 P1 P2 P3            (gets everything too)
```
**Say:** "Same group = share the partitions. Different groups = each gets every record. Max parallel consumers in one group = number of partitions."

**Slide 14: Offsets & delivery (3 min).** Cookbook bookmark.
```
  commit, then process  → crash = LOST       (at-most-once)
  process, then commit  → crash = REPEATED   (at-least-once) ✅ usual
```
**Say:** "So consumers must handle duplicates: use unique event ids or upserts. And because the bookmark is just a number, you can **rewind** it to replay."

**Slide 15: Retention vs compaction (2 min).**
- Events ("payment made") → delete after N days.
- State ("current account balance") → keep only the latest per key. A null value = delete (tombstone).

**Slide 16: KRaft, one slide only (1 min).** "Kafka used to need ZooKeeper. Since 4.0 it manages itself with a small group of controllers that vote by majority. If a tutorial shows `--zookeeper`, it's outdated."

### 0:40–0:50 · Live demo (10 min)

Show what you just explained. **Start the cluster before the session.** See section 5.

| # | Show | Proves |
|---|---|---|
| 1 | Create `orders`: 3 partitions, RF 3; describe it | Partitions, leaders spread, ISR |
| 2 | Produce `order-1:created`, `order-2:created`, `order-1:paid`, `order-1:delivered` | Keys |
| 3 | Consume with partition + offset printed | Same key → same partition, in order; offsets per partition |
| 4 | Two consumers in group `email`; produce more | The group splits partitions |
| 5 | Stop both, produce 5, describe the group | **Lag**; records wait safely |
| 6 | `docker stop kafka-2`, describe topic | New leader, ISR shrinks, nothing lost |

### 0:50–0:55 · When to use it (2 slides)

**Slide 17: Kafka vs Celery vs Redis.**
```
  CELERY  "Please DO this job"    → one worker runs it, then it's gone
  KAFKA   "This HAPPENED"         → kept, every interested system reads it
  REDIS   "Remember this, FAST"   → cache, counters, locks
```
| Need | Use |
|---|---|
| Send a welcome email | Celery |
| "Order paid" → billing, notifications, analytics | Kafka |
| Re-run last week's analytics after a bug fix | Kafka (replay) |
| Cache permissions for 5 minutes | Redis |

**Say:** "They work together: Kafka carries the fact to everyone; one consumer may start a Celery task to do a job."

**Slide 18: Where rdash already uses these ideas.**
- `integrations/data/kafka/` publishes integration events with `confluent-kafka` to Azure Event Hubs (Kafka protocol). Key = org id → each org's events stay in order.
- `event_log` is a CDC pipeline: it turns committed Postgres changes into events, saves its bookmark in the same transaction, and uses stable ids so replays don't duplicate. Same ideas as Kafka consumers.

⚠️ Present the code observations as **"spot the concept"**, not as criticism of a teammate's code.

### 0:55–1:00 · Recap & Q&A (1 slide)

**Slide 19: The life of a record.**
```
  produce(key) → bytes → partition by key → leader → ISR copies → acks
  → each group reads → process → commit → cleaned by retention/compaction
```
**Say:** "If you can tell this story, you understand Kafka." Then open Q&A (section 6).

---

## 5. Demo runbook

### Day before
- [ ] `docker pull apache/kafka:latest` (the image download is the slowest part; don't do it on conference Wi-Fi)
- [ ] Run the whole demo once end to end, timing it
- [ ] Record a screen capture as a **backup** in case anything fails live
- [ ] Increase terminal font size; light theme on a projector

### 10 minutes before
```bash
cd ~/Desktop/Kafka
docker compose up -d
docker compose ps
```
Open 4 terminal tabs, each with:
```bash
docker exec -it --workdir /opt/kafka/bin kafka-1 sh
```
Label them: **ADMIN**, **PRODUCER**, **CONSUMER-1**, **CONSUMER-2**.

### During the demo (B = `kafka-1:19092`)
```bash
# ADMIN: topic
./kafka-topics.sh --bootstrap-server kafka-1:19092 --create --topic orders --partitions 3 --replication-factor 3 --config min.insync.replicas=2
./kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic orders

# PRODUCER: keyed records
./kafka-console-producer.sh --bootstrap-server kafka-1:19092 --topic orders \
  --producer-property acks=all --property parse.key=true --property key.separator=:

# CONSUMER-1: see partitions and offsets
./kafka-console-consumer.sh --bootstrap-server kafka-1:19092 --topic orders --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true

# CONSUMER-1 and CONSUMER-2: same group
./kafka-console-consumer.sh --bootstrap-server kafka-1:19092 --topic orders --group email \
  --property print.key=true --property print.partition=true

# ADMIN: lag
./kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group email

# Your Mac: kill a broker, then describe the topic again in ADMIN
docker stop kafka-2
```

### After
```bash
docker start kafka-2          # if you want to show it rejoining
docker compose down -v        # clean up
```

### If something breaks
| Problem | Do this |
|---|---|
| Image won't download | Switch to the recorded demo |
| Command errors on stage | Say "this is why we rehearse", switch to the recording, move on. Don't debug live |
| Consumer shows nothing | Check the topic name, add `--from-beginning`, or produce one more record |
| Don't stop 2 of 3 nodes | They are also the controllers: no majority = the cluster can't make decisions |

---

## 6. Q&A bank: likely questions with short answers

| Question | Answer |
|---|---|
| Why not just use a database table? | You can't efficiently fan out one row to many readers, each at its own pace, with replay and ordered streaming at high volume. Kafka is built for that; a DB is built for queries. |
| Why not Celery for this? | Celery runs a **job** once and removes it. Kafka keeps a **fact** for many readers and lets you replay. Use both: Kafka for events, Celery for jobs. |
| How is it different from RabbitMQ? | RabbitMQ deletes messages after they're acknowledged and focuses on routing. Kafka keeps them, allows replay, and handles much higher throughput. |
| How many partitions should a topic have? | Enough for the max number of parallel consumers you'll need. You can add more later but never remove them, and adding breaks key→partition order. |
| Is the whole topic ordered? | No, only each partition. Use a key so related events share a partition. |
| Can a message be delivered twice? | Yes, with at-least-once. Make processing idempotent (unique ids, upserts). |
| Is exactly-once real? | Inside Kafka (read → write → commit), yes, with transactions. For external effects like an email, you get it by at-least-once + idempotent handling. |
| Can I delete one specific message? | Not directly. Wait for retention, or in a compacted topic send a tombstone (key + null value). |
| How big can a message be? | About 1 MB by default. Kafka is for small events; put big files in storage and send a link. |
| What happens if a consumer is down for days? | Records wait, as long as retention is longer than the outage. Otherwise the oldest are deleted before it reads them. |
| Do we have to run it ourselves? | No. Managed options: Azure Event Hubs (Kafka protocol, which rdash already uses), Confluent Cloud, AWS MSK. |
| What about ZooKeeper? | Removed in Kafka 4.0. Kafka now manages its own metadata (KRaft). |
| What about schemas changing? | Kafka doesn't check formats. Teams use a schema registry (Avro/Protobuf/JSON Schema) so producers and consumers stay compatible. |

If you don't know an answer: "Good question, I'll check and post the answer in the channel." Then do it.

---

## 7. What to leave out (keep it for follow-ups)

| Topic | Why skip it |
|---|---|
| Segment files, high watermark | Internals; not needed to use Kafka well |
| Raft voting details | One slide on KRaft is enough |
| Transactions internals | Mention that exactly-once exists; don't explain the protocol |
| Kafka Streams, Connect, ksqlDB | A whole session of their own |
| Security (SASL, ACLs, TLS) | Ops topic |
| Tuning (`linger.ms`, compression, batch size) | One sentence at most |

Offer a **follow-up session**: the demo project (food-delivery event platform), exactly-once in practice, and the outbox/CDC pattern for Django.

---

## 8. Material to share

- **Before:** a one-line teaser in the channel: "Ever added 'one more API call' because another team needed your data? Kafka session on <date>."
- **After:** share
  - the slides
  - this folder's lesson notes (`01-…` to `12-…`) as reading material
  - `11-cli-hands-on.md` + `docker-compose.yml` so people can run the labs themselves
  - the answers to any questions you promised to follow up on

## 9. Timing variants

| Length | Change |
|---|---|
| **30 min** | Hook 3, What 5, How 15 (skip compaction + KRaft), demo 5 (steps 1–4 only), When 2. No live broker kill. |
| **45 min** | Drop the KRaft slide and demo step 6; shorten Q&A. |
| **90 min** | Add the full demo incl. replay and compaction (lesson 11 Labs 6–7), the dual-write/outbox problem from lesson 12, and a 10-minute hands-on where people run Lab 1–4 on their own laptops. |

## 10. Rehearsal checklist

- [ ] Can I tell the **life of a record** without slides?
- [ ] Can I explain each analogy in under 30 seconds?
- [ ] Did I run the demo twice, and do I have the recording?
- [ ] Did I time the session? (Most first runs go 20% over: cut, don't rush.)
- [ ] Did I practise the 3 differences slide until it's crisp?
- [ ] Do I know which slides to skip if I'm running late? (Compaction, KRaft.)
