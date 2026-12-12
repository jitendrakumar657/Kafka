# Lesson 5: Replication, leader and ISR

> **Replication** = keep copies of every partition on several brokers, so a dead broker loses nothing.
> **Leader** = the one copy that handles reads and writes. **Followers** = copies that keep themselves in sync with it.
> **ISR** (in-sync replicas) = the copies that are fully caught up with the leader.

## The problem from lesson 4

```
  Broker 1 ✅ P0     Broker 2 ✅ P1     Broker 3 💀 P2
                                              │
                          P2 is offline: can't read, can't write ❌
```

Fix: never keep just one copy.

## Analogy: a head chef and two trainees

```
  👨‍🍳 Head chef (leader)        writes every new order into THE recipe book
  🧑‍🍳 Trainee 1  (follower)     copies each new entry into their own book
  🧑‍🍳 Trainee 2  (follower)     copies each new entry into their own book

  Customers only talk to the head chef.
  Head chef falls ill? A trainee whose book is up to date takes over. 🔁
  A trainee who fell behind can't take over: their book is missing orders.
```

| Kitchen | Kafka |
|---|---|
| Recipe book | Partition |
| Head chef | **Leader** replica |
| Trainees | **Follower** replicas |
| Trainees whose book is up to date | **ISR** |

## Replication factor (RF)

**RF = how many copies of each partition exist, counting the original.** Set per topic, e.g. `--replication-factor 3`.

```
  Topic orders, 3 partitions, RF = 3, 3 brokers

             Broker 1        Broker 2        Broker 3
  P0       👑 leader         follower        follower
  P1         follower      👑 leader         follower
  P2         follower        follower      👑 leader
```

- Each partition has **1 leader + (RF − 1) followers**, all on **different** brokers.
- **Leaders are spread** across brokers, so every broker does a fair share of the work.
- RF can't be bigger than the number of brokers. Two copies on the same broker would die together.
- Common choice: **RF = 3** in production. RF = 1 only for local dev.

## Leader and followers: who does what

```
  Producer ──write──► 👑 Leader (Broker 2) ──► Consumer reads here
                          │
                ┌─────────┴─────────┐
                ▼ fetch             ▼ fetch
          Follower (B1)       Follower (B3)       followers PULL new records
                                                  from the leader and append
                                                  them in the same order,
                                                  at the same offsets
```

| | Leader | Follower |
|---|---|---|
| Takes writes from producers | ✅ | ❌ |
| Serves reads to consumers | ✅ (by default) | ❌ (by default) |
| Job | Be the "real" partition | Stay an exact copy, ready to take over |

Clients learn which broker leads each partition from the **metadata** (lesson 4).

## ISR: the copies that are caught up

```
  Leader     [0][1][2][3][4][5]        ✅ in ISR (leader always is)
  Follower A [0][1][2][3][4][5]        ✅ in ISR, fully caught up
  Follower B [0][1][2]                 ❌ out of ISR, fell behind
                                           (slow disk, network trouble, crashed)
```

- A follower stays in the ISR while it keeps up. If it falls behind for too long (default **30 seconds**), the leader drops it from the ISR.
- When it catches up again, it **rejoins** the ISR.
- **Only ISR members can become the new leader.** They have all the data.

## When the leader's broker dies

```
  BEFORE                                AFTER
  P1: 👑 Broker 2  ISR = {2, 1, 3}      P1: 💀 Broker 2
        Broker 1                              👑 Broker 1   ◄── promoted
        Broker 3                                 Broker 3      ISR = {1, 3}

  ① Controller notices Broker 2 is gone
  ② Picks a new leader from the ISR
  ③ Updates the metadata → clients reconnect to Broker 1 and carry on
```

No data lost, because the new leader was in sync. When Broker 2 comes back, it rejoins as a **follower** and catches up.

**Unclean leader election:** if **no** ISR member is left, Kafka can either wait for one to return (default) or promote an out-of-sync copy and **lose** the records it was missing. The default is to wait: Kafka chooses no data loss over staying available.

## Consumers only see "safe" records

```
  Leader     [0][1][2][3][4][5]
  Follower A [0][1][2][3][4]
  Follower B [0][1][2][3][4]
                           ▲
                     high watermark: everything up to here is on ALL ISR copies
  Consumers can read 0–4. Record 5 isn't visible until the followers copy it.
```

This stops a consumer from reading a record that could vanish if the leader died right now.

## How many failures can you survive?

| RF | Brokers that can die without losing data |
|---|---|
| 1 | 0 |
| 2 | 1 |
| 3 | **2** |

A related producer setting, **`min.insync.replicas`** (often 2 with RF = 3), decides how many ISR copies must have a write before it counts as done. That pairs with the producer's `acks` setting in lesson 6.

## Example: food-delivery `orders`, RF = 3, 3 brokers

1. Producer sends `order-901 paid` → P2's leader on Broker 3.
2. Followers on Brokers 1 and 2 fetch it. Now all 3 have it.
3. Broker 3 crashes. Controller makes Broker 1 the leader of P2.
4. The notification service keeps reading P2 from Broker 1. Nothing missed.

## Common confusions

| Question | Answer |
|---|---|
| Is a replica the same as a partition? | A replica is one **copy** of a partition. RF = 3 means each partition has 3 replicas. |
| Do followers help with load? | Not by default. Leaders do the reading and writing; followers are backups. Spreading leaders across brokers is what shares the load. |
| Does RF = 3 mean 3× faster? | No. It means 3 copies for safety. Speed comes from partitions (lesson 3). |
| Can I pick which broker is leader? | Kafka picks and spreads leaders. You normally don't. |
| Is replication the same as a backup? | No. It protects against broker failure. Deleting a topic deletes every copy. |

## How to explain it to someone
**Head chef and trainees** → RF = number of copies → **leader** takes all reads and writes, **followers** copy it → **ISR** = followers that are caught up → leader dies, an ISR follower takes over, nothing lost.

## Quiz
1. A topic has 4 partitions and RF = 3. How many partition copies exist in total, and how many of them are leaders?
2. What is the ISR, and why can only ISR members become the new leader?
3. RF = 3, Broker 2 is the leader for P1, and Broker 2 crashes. Walk through what happens next.

### My answers
(write here)
