# Lesson 1: What is Kafka, and why does it exist?

> **Kafka = a fast, durable archive of events that sits between systems.**
> Producers write once. Any number of consumers read, at their own pace. Neither knows the other exists.

## The problem: everything wired to everything

```
        BEFORE KAFKA (tight coupling)

  Order service ───────┬──────► Email service
        │  └───────────┼──────► Analytics  ◄── slow / down?
        └──────────────┼──────► Inventory
  Payment service ─────┴──────► Analytics      every sender feels it
        └─────────────────────► Email service

  5 systems  →  up to 20 connections to build and maintain
```

## The fix: one archive in the middle

```
        AFTER KAFKA (decoupled)

  Order service ──┐                     ┌──► Email service
  Payment service ┼──►  ╔═══════════╗  ─┼──► Analytics
  IoT sensors   ──┘     ║   KAFKA   ║   └──► Inventory
                        ╚═══════════╝
    PRODUCERS            the archive          CONSUMERS
   (write events)                           (read events)

  Each system talks only to Kafka. A slow consumer slows down nobody else.
```

## Analogy: a newspaper office with a permanent archive

| Newspaper | Kafka |
|---|---|
| Reporter files a story | **Producer** writes an event |
| Numbered archive of stories | **Kafka** |
| Reader reads when they like | **Consumer** reads at its own pace |
| Story stays after reading | Event stays until retention runs out |
| Reporter doesn't know the readers | Producers and consumers are decoupled |

## Kafka vs a plain queue: 3 differences

```
  PLAIN QUEUE                            KAFKA
  ───────────                            ─────
  [m1][m2][m3] ──► reader takes m1       [m1][m2][m3]  ◄── stays put
                   m1 is GONE             ▲    ▲    ▲
                                          │    │    └─ Analytics (at m3)
                                          │    └────── Email     (at m2)
                                          └─────────── Replay from m1 anytime
```

| | Plain queue | Kafka |
|---|---|---|
| ① Reading deletes the message? | Yes | **No** |
| ② Many readers of the same message? | No, one reader gets it | **Yes**, each keeps its own position |
| ③ Replay old messages? | No | **Yes**, until retention expires |

## The definition, word by word
*"A fast, scalable, durable, fault-tolerant publish-subscribe messaging system"*

| Word | Means |
|---|---|
| ⚡ **Fast** | Huge volumes: trillions of messages a day at LinkedIn and Netflix |
| 📈 **Scalable** | More load? Add more machines |
| 💾 **Durable** | Written to disk, so a restart loses nothing |
| 🛡️ **Fault tolerant** | Copies live on several machines, so one dying stops nothing |
| 📢 **Publish-subscribe** | Producers publish; anyone interested subscribes |

## Where it's used
`click tracking` · `log collection from many servers` · `IoT sensor streams` · `real-time analytics` · `replay after a bug fix`

## Common questions
| Question | Answer |
|---|---|
| Is it a database? | No. It stores data, but its job is moving streams of events, not answering "find order 55". |
| Is it just RabbitMQ? | Same family, but built for far higher throughput and for keeping and replaying data. |

## How to explain it to someone
**Pain** (everything wired together) → **archive analogy** → **3 differences** (no delete, many readers, replay) → expect "why not a database?"

## Quiz
1. In your own words, what problem does putting Kafka between systems solve?
2. If 3 services all want the same "order created" message, what happens to the message after the first service reads it?
3. Pick two of "fast, scalable, durable, fault tolerant" and explain what they mean.

### My answers
(write here)
