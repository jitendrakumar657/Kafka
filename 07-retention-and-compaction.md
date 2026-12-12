# Lesson 7: Retention and compaction

> **Retention** = how long Kafka keeps records before deleting old ones (default: 7 days).
> **Compaction** = instead of deleting by age, keep only the **latest record for each key**.
> Both are set per topic with `cleanup.policy`: `delete` (default), `compact`, or both.

## Why delete anything at all?

```
  Producers write forever ──► [■■■■■■■■■■■■■■■■■■■■■■■■■■■■■■...]  ──► disk full 💥
```

Lesson 1 said "reading doesn't delete". So **something else** must clean up, or the disk fills. Kafka cleans up by **time/size** (retention) or by **key** (compaction). **Whether anyone has read a record plays no part.**

## Analogies

| Policy | Analogy |
|---|---|
| `delete` | 📹 **CCTV**: footage is kept 7 days, then the oldest is wiped, whether anyone watched it or not |
| `compact` | 📇 **Phone contacts**: you don't keep every number a friend ever had, only their **latest** one |

## First: a partition is stored as segment files

```
  Partition P0 on disk
  ┌──────────────┬──────────────┬──────────────┬──────────────┐
  │ segment 1    │ segment 2    │ segment 3    │ segment 4    │
  │ offsets 0–999│ 1000–1999    │ 2000–2999    │ 3000–...     │ ◄── ACTIVE: new writes go here
  └──────────────┴──────────────┴──────────────┴──────────────┘
    oldest, closed                                 never deleted or compacted
```

- A partition isn't one giant file. It's a chain of **segments** (default up to 1 GB each).
- When a segment fills, it's **closed** and a new active one starts.
- Cleanup works on **closed segments only**, and `delete` removes a **whole segment at a time**.

## Part 1: `cleanup.policy = delete` (time/size retention)

```
  retention.ms = 7 days

  Day 1   Day 3   Day 6   Day 9   Day 10 (today)
  ┌──────┬──────┬──────┬──────┬──────┐
  │ seg1 │ seg2 │ seg3 │ seg4 │ seg5 │
  └──────┴──────┴──────┴──────┴──────┘
   ✂️ deleted                  newest record in seg1 is older than 7 days → whole segment goes
```

| Setting | Meaning | Default |
|---|---|---|
| `retention.ms` | Delete segments whose newest record is older than this | 7 days |
| `retention.bytes` | Delete oldest segments once a **partition** is bigger than this | unlimited (`-1`) |

- If both are set, whichever limit is hit first wins.
- `retention.ms = -1` keeps data **forever**.
- Data can live a bit **longer** than 7 days, because a segment is only deleted when **all** of it is old enough.

### Offsets don't restart

```
  Before:  offsets 0 ─────────────── 5000
  After:   offsets     2000 ──────── 5000     ◄── 0–1999 gone forever
                       ▲
                 log start offset (the earliest offset you can still read)
```

### The slow-consumer trap

```
  Email service was down for 10 days. Its bookmark: offset 500.
  Retention already deleted offsets 0–1999.

  Consumer: "give me offset 500"   Kafka: "doesn't exist anymore" ❌
  → it jumps to the earliest or latest offset (setting in lesson 9)
  → records 500–1999 were never processed
```

**Retention must be longer than the longest outage you expect your consumers to have.**

## Part 2: `cleanup.policy = compact` (keep latest per key)

```
  BEFORE compaction
  offset:  0           1          2           3          4            5
         ┌───────────┬──────────┬───────────┬──────────┬────────────┬───────────┐
         │ user-1    │ user-2   │ user-1    │ user-3   │ user-2     │ user-1    │
         │ city=Pune │ city=Goa │ city=Delhi│ city=Agra│ city=Surat │ city=Mumbai│
         └───────────┴──────────┴───────────┴──────────┴────────────┴───────────┘

  AFTER compaction
  offset:  3           4            5
         ┌───────────┬────────────┬────────────┐
         │ user-3    │ user-2     │ user-1     │
         │ city=Agra │ city=Surat │ city=Mumbai│     ◄── one record per key: the latest
         └───────────┴────────────┴────────────┘
```

- A background **cleaner** keeps only the **newest record per key** and removes the older ones.
- Remaining records keep their **original offsets and order**. There are just **gaps** (0, 1, 2 are gone).
- **Every record needs a key**. Without one, Kafka can't tell what's "the same thing". Compacted topics reject records with no key.
- Compaction is **eventual**: until the cleaner runs, old versions are still there. The **active segment** is never compacted. Consumers must cope with seeing older versions too.

### Deleting a key: tombstones

```
  │ user-2      │          │ user-2     │
  │ city=Surat  │   ──►    │ value=null │  ◄── tombstone: "user-2 is deleted"
                                 │
                 after compaction, user-2's old records are removed,
                 then after delete.retention.ms (default 1 day) the tombstone too
```

The tombstone stays for a day so consumers that read it learn "user-2 was deleted" before it vanishes.

### Why compaction is useful

A new consumer can read a compacted topic from offset 0 and rebuild the **current state of every key**, without wading through years of history.

```
  [ user-profiles (compacted) ]  ──read from start──►  New cache service
                                                       { user-1: Mumbai,
                                                         user-2: (deleted),
                                                         user-3: Agra }
```

Kafka itself does this: it stores every consumer group's bookmarks in an internal compacted topic, `__consumer_offsets`.

## Part 3: `compact,delete` (both)

Keep the latest per key, **and** drop anything older than the retention time. Good for "latest state, but nothing older than 30 days".

## Which policy when?

| Topic holds... | Policy | Example |
|---|---|---|
| Events: things that happened | `delete` | `orders.created`, clicks, logs, GPS pings |
| Current state: the latest value per thing | `compact` | user profiles, product prices, settings |
| Latest state, but only recent | `compact,delete` | active sessions |

This links back to lesson 2: **event style → `delete`**, **full-snapshot style → `compact`**.

## Example: food-delivery app

| Topic | Policy | Why |
|---|---|---|
| `orders` | `delete`, 7 days | Consumers process within hours; a week covers outages |
| `rider-locations` | `delete`, 1 hour | Old GPS pings are useless and there are millions |
| `restaurant-menus` | `compact` | New services need every restaurant's **current** menu |

## Common confusions

| Question | Answer |
|---|---|
| Does Kafka delete a record once it's been read? | No. Only retention or compaction removes records. Reading never does. |
| Does retention count from when the record was read? | No. It goes by the record's timestamp, not by reads. |
| Is it deleted at exactly 7 days? | No. Whole segments are deleted, so it can be a bit later. |
| Does compaction keep only one record per key at all times? | No. It's eventual; recent duplicates exist until the cleaner runs. |
| Does compaction change offsets? | No. Offsets stay the same, with gaps where records were removed. |
| Is compaction a way to save disk on any topic? | Only if records have keys and you only care about the latest per key. |

## How to explain it to someone
Reading doesn't delete, so Kafka needs cleanup → **delete**: CCTV, old segments wiped after N days → **compact**: phone contacts, keep the latest per key, null value = tombstone → events use delete, current state uses compact.

## Quiz
1. A consumer was down for 10 days and the topic's retention is 7 days. What happens when it comes back, and how would you avoid it?
2. A compacted topic has: `user-1 → Pune`, `user-2 → Goa`, `user-1 → Delhi`, `user-2 → null`. After compaction (and the tombstone delay), what's left?
3. Should a `payments-made` topic use `delete` or `compact`? What about a `account-balance` topic? Why?

### My answers
(write here)
