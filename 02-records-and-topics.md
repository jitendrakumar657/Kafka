# Lesson 2: Records and topics

> **Record** = one event ("order 1 was created").
> **Topic** = a named, append-only list of records of one kind, kept in the order they arrived.

## Analogy: the newspaper's sections

```
  ARCHIVE
  ├── 📰 Sports     ← topic
  ├── 📰 Business   ← topic         each STORY is a record
  └── 📰 Weather    ← topic         each story goes into exactly ONE section
                                    old stories are never edited
                                    a correction = a NEW story
```

## Part 1: the record

```
┌─────────────────────────── RECORD ───────────────────────────┐
│ 🔑 KEY        "order-1"            which thing it's about     │
│ 📦 VALUE      { order data }       the payload (the data)     │
│ 🕒 TIMESTAMP  2026-12-11T10:15Z    when it happened           │
│ 🏷️ HEADERS    source=checkout-app  optional labels/metadata   │
└───────────────────────────────────────────────────────────────┘
```

- **Key** is optional. Records with the same key stay together and in order (lesson 6). It is **not** a unique ID: many records can share a key.
- **Small:** bytes to a few KB, ~1 MB limit by default. Not for videos.

### Kafka only sees bytes

```
  PRODUCER                        KAFKA                       CONSUMER
  {order data} ──serialize──►  01101001...  ──deserialize──►  {order data}
   (object)       → bytes     (just bytes,      bytes →         (object)
                               never checked)
```

Producer and consumer must agree on the format (JSON, Avro...). Kafka never validates it. Teams use a **schema registry**, a shared rulebook for formats, to keep both sides in sync.

## Part 2: the topic

```
  Topic: orders
           oldest                                            newest
          ┌─────────┬─────────┬─────────┬─────────┬─────────┐
          │ order-1 │ order-2 │ order-1 │ order-3 │ order-4 │ ◄── new records
          │ created │ created │ paid    │ created │ created │     go here ONLY
          └─────────┴─────────┴─────────┴─────────┴─────────┘
           ───────────── consumers read in this order ─────────►
```

| Property | Meaning |
|---|---|
| ➕ **Append-only** | New records only go at the end |
| 🔒 **Immutable** | Old records are never edited |
| ↔️ **Ordered** | Read in the order written (exactly: within a partition, lesson 3) |
| ⏳ **Retention** | Kept for a set time (default 7 days), read or not (lesson 7) |

This ordered, append-only list is called a **log**, which is why Kafka is called a "distributed commit log". Here "log" means a data structure, not an error-log file.

### The topic name is the only link between producers and consumers

```
  Order service ───write──► [ orders ]   ───read──► Email service
                                         ───read──► Analytics
  Payment service ─write──► [ payments ] ───read──► Analytics
                                         ───read──► Accounting
```

**Naming:** one topic per kind of event, with a consistent style such as `orders.created` or `payments.failed`. No giant `everything` topic and no topic per customer. Names are hard to change later.

## "Updating" a record: write a new one with the same key

```
  Topic: orders
  ┌────────────────────────────┬────────────────────────────┐
  │ 🔑 order-1                 │ 🔑 order-1                 │
  │ 📦 {                       │ 📦 {                       │
  │   "order_id": 1,           │   "order_id": 1,           │
  │   "customer": "Rahul",     │   "customer": "Rahul",     │
  │   "items": ["pizza","coke"]│   "items": ["pizza","coke"]│
  │   "amount": 450,           │   "amount": 450,           │
  │   "status": "created"      │   "status": "paid"   ◄─────┼── only this changed
  │ }                          │ }                          │
  └────────────────────────────┴────────────────────────────┘
     record 1 (still there)       record 2 (newer, so it wins)
```

### What goes in the new record? Your design choice, not a Kafka rule

Kafka doesn't know that "paid" replaces "created". To Kafka, both are just bytes with the same key.

| | Style 1: Event (what happened) | Style 2: State (full snapshot) |
|---|---|---|
| **Value** | `{"event":"OrderPaid","order_id":1,"amount":450}` | The whole order, as in record 2 above |
| **Consumer gets** | Only the change; must combine events to rebuild the order | A complete order; the newest record is the truth |
| **Good for** | Reacting to actions: send a "paid" message, start delivery | Keeping the latest version: cache, search index |

**Conventions that matter:**
1. ✅ Same key for every record about the same thing
2. ✅ One style per topic
3. 🪦 To delete: send the key with a **null value**. That's a **tombstone**.
4. 🔗 With style 2, **log compaction** (lesson 7) can keep only the latest record per key, so the topic becomes "current state of every order".

## Example: food-delivery app

| Event | Topic | Key | Value |
|---|---|---|---|
| Order placed | `orders` | `order-901` | `{"items":["pizza"],"total":450}` |
| Payment succeeds | `payments` | `order-901` | `{"status":"success","method":"UPI"}` |
| Rider GPS ping | `rider-locations` | `rider-17` | `{"lat":19.07,"lng":72.87}` |

```
  [ orders ] ────┬──► Notification service
  [ payments ] ──┤
                 └──► Analytics (reads all three, even a week later)
  [ rider-locations ] ──► Live map ──► Analytics
```

## Common confusions

| Question | Answer |
|---|---|
| Is a topic a database table? | Partly: named, holds one kind of record. But no update, no delete, no `WHERE id = 1`. Only append and read in order. |
| Is a topic a queue? | No. Reading doesn't remove the record; each consumer keeps its own position. |
| Does Kafka check my JSON? | No. It stores bytes. |

## How to explain it to someone
**Record** = one fact (key, value, timestamp, headers) → **topic** = named, append-only list of facts → **never edit, add a new fact with the same key** → Kafka only sees bytes.

## Quiz
1. Name the four parts of a record and say in one line what each is for.
2. Order 1's address changed after it was written to the `orders` topic. How do you "fix" it in Kafka?
3. Two records in the same topic both have the key `order-1`. Is that a problem? Why or why not?

### My answers
(write here)
