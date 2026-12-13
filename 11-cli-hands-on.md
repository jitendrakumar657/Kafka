# Lesson 11: CLI hands-on

> Run Kafka on your laptop with Docker and **see** lessons 2–10 happen: topics, partitions, keys, offsets, consumer groups, lag, replay, compaction, replication and failover.
> Modern Kafka (4.x, KRaft): no ZooKeeper, every command uses **`--bootstrap-server`**.

## What you need
- **Docker** (you have it). No Java needed: Kafka runs inside the container.
- Several terminal tabs. Each lab says which tab is which.

## The map of this lesson

```
  PART A: 1 broker  (container "kafka")            PART B: 3 brokers (docker compose)
  ─────────────────────────────────────            ──────────────────────────────────
  Lab 1  start Kafka, check KRaft                  Lab 8  replicas, leader, ISR
  Lab 2  topics & partitions                       Lab 9  kill a broker → failover
  Lab 3  produce with keys                         Lab 10 min.insync.replicas rejects writes
  Lab 4  consume: partitions & offsets
  Lab 5  consumer groups, lag
  Lab 6  replay by resetting offsets
  Lab 7  compaction & tombstones
```

## The Kafka tools (all in `/opt/kafka/bin` inside the container)

| Tool | Does | Lesson |
|---|---|---|
| `kafka-topics.sh` | create / list / describe / delete topics | 2, 3, 5 |
| `kafka-console-producer.sh` | type records into a topic | 2, 6 |
| `kafka-console-consumer.sh` | print records from a topic | 3, 8 |
| `kafka-consumer-groups.sh` | see groups, lag, reset offsets | 8, 9 |
| `kafka-configs.sh` | view / change topic settings | 7 |
| `kafka-metadata-quorum.sh` | see the KRaft controllers | 10 |

---

# PART A: one broker

## Lab 1: start Kafka and look at KRaft (lesson 10)

**Tab 1 (your Mac):**
```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
docker logs kafka | tail -5
```

Open a shell **inside** the container, in the tools folder. Use this in every tab for Part A:
```bash
docker exec -it --workdir /opt/kafka/bin kafka sh
```

Inside, check the controller quorum:
```bash
./kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

👀 **Look for:** `LeaderId: 1`, `CurrentVoters: [1...]`. One node is broker **and** controller (combined mode). No ZooKeeper anywhere.

## Lab 2: topics and partitions (lessons 2, 3)

```bash
./kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 3 --replication-factor 1

./kafka-topics.sh --bootstrap-server localhost:9092 --list

./kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
```

👀 **Look for:**
```
Topic: orders  PartitionCount: 3  ReplicationFactor: 1
  Partition: 0  Leader: 1  Replicas: 1  Isr: 1
  Partition: 1  Leader: 1  Replicas: 1  Isr: 1
  Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```
3 partitions, all on broker 1 (the only one). RF 1 = no copies. Part B fixes that.

## Lab 3: produce records with keys (lessons 2, 6)

**Tab 2 (producer):**
```bash
./kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders \
  --property parse.key=true --property key.separator=:
```

Type one line per record, `key:value`, Enter after each:
```
order-1:created
order-2:created
order-1:paid
order-3:created
order-1:delivered
order-2:paid
```

`Ctrl+C` to stop. (If your Kafka version warns that `--property` is deprecated, use `--reader-property` instead. Same meaning.)

## Lab 4: consume and see partitions and offsets (lesson 3)

**Tab 3 (consumer):**
```bash
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders \
  --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true
```

(Newer versions may prefer `--formatter-property` over `--property` here.)

👀 **Look for** something like:
```
Partition:1  Offset:0  order-1  created
Partition:1  Offset:1  order-1  paid
Partition:1  Offset:2  order-1  delivered
Partition:0  Offset:0  order-2  created
Partition:0  Offset:1  order-2  paid
Partition:2  Offset:0  order-3  created
```

✅ All `order-1` records: **same partition**, in order (lesson 3).
✅ Offsets start at **0 in each partition** (offsets are per partition).
✅ Output may interleave partitions differently: order is only guaranteed **inside** a partition.

Run the same command again: you get **the same records again**. Reading doesn't delete (lesson 1). `Ctrl+C` to stop.

## Lab 5: consumer groups and lag (lesson 8)

**Tab 3 and Tab 4:** start the **same** command in both, with a group:
```bash
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders \
  --group email-service \
  --property print.key=true --property print.partition=true
```

**Tab 2:** produce more records (same command as Lab 3): `order-4:created`, `order-5:created`, `order-1:refunded`, `order-6:created` ...

👀 **Look for:** each record shows up in **only one** of Tab 3 / Tab 4, and each tab only shows **its own** partitions. That's the group splitting the work.

**Tab 1:** see who owns what:
```bash
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group email-service
```
```
GROUP          TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID ...
email-service  orders  0          4               4               0    console-consumer-aaa
email-service  orders  1          5               5               0    console-consumer-aaa
email-service  orders  2          3               3               0    console-consumer-bbb
```
`CURRENT-OFFSET` = committed bookmark, `LAG` = how far behind (lesson 9).

**Now see lag grow:**
1. Stop **both** consumers (`Ctrl+C` in Tab 3 and 4).
2. Produce 5 more records in Tab 2.
3. Describe the group again in Tab 1.

👀 `LAG` is no longer 0. The records wait safely in Kafka. Start one consumer again: it catches up and lag returns to 0. **Kill one of two running consumers** and watch the other take over its partitions (rebalance).

**A second group gets everything:**
```bash
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders \
  --group analytics --from-beginning --property print.key=true
```
👀 Every record from the start, even though `email-service` already read them.

## Lab 6: replay by resetting offsets (lesson 9)

Stop **all** `analytics` consumers first (reset needs an inactive group). Then **Tab 1:**
```bash
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group analytics --topic orders --reset-offsets --to-earliest --dry-run

./kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group analytics --topic orders --reset-offsets --to-earliest --execute
```
`--dry-run` shows what would change; `--execute` does it.

Start the `analytics` consumer again (without `--from-beginning`): 👀 it re-reads **everything**. Nothing was sent again; you just moved the bookmark.

Other targets to try: `--shift-by -2`, `--to-offset 1`, `--to-datetime 2026-12-13T10:00:00.000`.

## Lab 7: compaction and tombstones (lesson 7)

Create a compacted topic with settings that make compaction happen fast (demo only):
```bash
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic user-profiles \
  --partitions 1 --replication-factor 1 \
  --config cleanup.policy=compact \
  --config segment.ms=5000 \
  --config min.cleanable.dirty.ratio=0.01 \
  --config delete.retention.ms=5000
```

See its settings:
```bash
./kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name user-profiles
```

Produce (Tab 2, with `--topic user-profiles` and the same key properties as Lab 3):
```
user-1:Pune
user-2:Goa
user-1:Delhi
user-3:Agra
user-1:Mumbai
```

Wait ~30 seconds, then produce **one more** record so the old segment closes (the active segment is never compacted):
```
user-4:Surat
```

Wait another ~30 seconds, then read from the beginning (Lab 4 command with `--topic user-profiles`).

👀 **Look for:** `user-1` appears **once**, as `Mumbai`. `Pune` and `Delhi` are gone, and the offsets have **gaps**. If you still see old values, wait a bit more and add another record: compaction is eventual.

**Tombstone:** the console producer can't send a true null value, so see it with Python later (lesson 12 demo). For now, know that `key + null value` is a tombstone.

**Clean up Part A:**
```bash
exit
docker rm -f kafka
```

---

# PART B: three brokers (replication and failover)

Uses `docker-compose.yml` in this folder: 3 nodes, each broker **and** controller, so 3 brokers and a 3-controller KRaft quorum.

**Tab 1 (your Mac), in this folder:**
```bash
cd ~/Desktop/Kafka
docker compose up -d
docker compose ps
```

Open a shell in `kafka-1` (use this for all Part B commands):
```bash
docker exec -it --workdir /opt/kafka/bin kafka-1 sh
```
Inside the network, the brokers are `kafka-1:19092`, `kafka-2:19092`, `kafka-3:19092`.

Check the quorum (lesson 10):
```bash
./kafka-metadata-quorum.sh --bootstrap-server kafka-1:19092 describe --status
```
👀 `CurrentVoters` shows 3 controllers; one is `LeaderId`.

## Lab 8: replicas, leader, ISR (lesson 5)

```bash
./kafka-topics.sh --bootstrap-server kafka-1:19092 --create --topic payments \
  --partitions 3 --replication-factor 3 --config min.insync.replicas=2

./kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic payments
```
```
Partition: 0  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
Partition: 1  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
Partition: 2  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
```
✅ Each partition: 3 replicas on 3 different brokers.
✅ **Leaders spread** across brokers 1, 2, 3.
✅ ISR = all 3: everyone is caught up.

Produce a few records with `acks=all` (lesson 6):
```bash
./kafka-console-producer.sh --bootstrap-server kafka-1:19092 --topic payments \
  --producer-property acks=all --property parse.key=true --property key.separator=:
```
```
acct-1:paid-500
acct-2:paid-200
acct-3:paid-900
```

## Lab 9: kill a broker, watch failover (lessons 4, 5)

**Tab 2 (your Mac):**
```bash
docker stop kafka-2
```

**Tab 1 (inside kafka-1), after ~10 seconds:**
```bash
./kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic payments
```
```
Partition: 0  Leader: 3  Replicas: 2,3,1  Isr: 3,1      ◄── leader moved 2 → 3
Partition: 1  Leader: 3  Replicas: 3,1,2  Isr: 3,1      ◄── 2 dropped from ISR
Partition: 2  Leader: 1  Replicas: 1,2,3  Isr: 1,3
```
✅ Broker 2 is gone from every ISR.
✅ Any partition it led got a **new leader from the ISR**.
✅ `Replicas` still lists 2: it's still assigned, just not in sync.

Consume everything: 👀 **no record lost**.
```bash
./kafka-console-consumer.sh --bootstrap-server kafka-1:19092 --topic payments \
  --from-beginning --property print.key=true
```

Produce more: still works, because ISR = 2 and `min.insync.replicas=2`.

**Bring it back (Tab 2):**
```bash
docker start kafka-2
```
Describe again after ~20 seconds: 👀 `2` is back in every ISR. It rejoined as a **follower** and caught up. Leadership moves back to it later (preferred leader election, every few minutes by default).

## Lab 10: `min.insync.replicas` rejects writes (lessons 5, 6)

Make a strict topic that needs **all 3** copies in sync:
```bash
./kafka-topics.sh --bootstrap-server kafka-1:19092 --create --topic strict \
  --partitions 1 --replication-factor 3 --config min.insync.replicas=3
```

Stop one broker (Tab 2): `docker stop kafka-3`

Produce with `acks=all` and short timeouts, so the error shows quickly:
```bash
./kafka-console-producer.sh --bootstrap-server kafka-1:19092 --topic strict \
  --producer-property acks=all \
  --producer-property request.timeout.ms=5000 \
  --producer-property delivery.timeout.ms=15000
```
Type `hello` and Enter.

👀 **Look for** an error mentioning **`NOT_ENOUGH_REPLICAS`** (`NotEnoughReplicasException`). ISR = 2, the topic requires 3, so Kafka **refuses** rather than confirm a write it can't protect. Reads still work.

Now try with `acks=1` instead of `acks=all`: 👀 it **succeeds**. `min.insync.replicas` only applies to `acks=all`.

`docker start kafka-3`, and the `acks=all` write works again.

⚠️ Don't stop **two** of the three nodes in this setup: they're also the KRaft controllers, so 1 of 3 left = **no majority**, and the cluster can't make decisions (lesson 10).

**Clean up Part B (Tab 2):**
```bash
docker compose down -v
```

---

## Cheat sheet

```bash
# topics
kafka-topics.sh --bootstrap-server B --create --topic T --partitions 3 --replication-factor 3
kafka-topics.sh --bootstrap-server B --list
kafka-topics.sh --bootstrap-server B --describe --topic T
kafka-topics.sh --bootstrap-server B --alter --topic T --partitions 6      # can only increase
kafka-topics.sh --bootstrap-server B --delete --topic T

# produce / consume
kafka-console-producer.sh --bootstrap-server B --topic T --property parse.key=true --property key.separator=:
kafka-console-consumer.sh --bootstrap-server B --topic T --from-beginning --group G \
  --property print.key=true --property print.partition=true --property print.offset=true

# groups
kafka-consumer-groups.sh --bootstrap-server B --list
kafka-consumer-groups.sh --bootstrap-server B --describe --group G
kafka-consumer-groups.sh --bootstrap-server B --group G --topic T --reset-offsets --to-earliest --execute

# configs
kafka-configs.sh --bootstrap-server B --describe --entity-type topics --entity-name T
kafka-configs.sh --bootstrap-server B --alter --entity-type topics --entity-name T --add-config retention.ms=86400000

# KRaft
kafka-metadata-quorum.sh --bootstrap-server B describe --status
```

## Common confusions

| Question | Answer |
|---|---|
| Tutorial says `--zookeeper localhost:2181`? | Outdated. Kafka 4.x only accepts `--bootstrap-server`. |
| Why `kafka-1:19092` inside but `localhost:29092` from my Mac? | Inside Docker, brokers know each other by container name. Your Mac reaches them through the mapped ports. |
| Console consumer without `--group` — no group? | It gets a temporary random group, so its bookmarks aren't kept. |
| `--from-beginning` did nothing the 2nd time? | With a `--group` that already has bookmarks, it continues from the bookmark. `--from-beginning` only applies when there's none. |
| Compaction didn't happen? | It's eventual and skips the active segment. Wait, add a record, wait again. |

## How to explain it to someone
Kafka runs in one Docker command → `kafka-topics` makes and inspects topics → the console producer and consumer show keys, partitions and offsets → `kafka-consumer-groups` shows lag and moves bookmarks → with 3 brokers you can stop one and **watch** a new leader take over with nothing lost.

## Quiz (answer from what you saw)
1. In Lab 4, which partition did all `order-1` records land in, and what were their offsets?
2. In Lab 9, after stopping `kafka-2`, what changed in `Leader` and `Isr`, and what stayed the same in `Replicas`?
3. In Lab 10, why did `acks=all` fail but `acks=1` succeed on the same topic?

### My answers
(write here)
