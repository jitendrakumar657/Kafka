# Live Purchase Order Tracker: a Kafka demo

Purchase orders flow through Kafka (`created → approved → delivered`). Consumers react to them, a dashboard shows the cluster, and you break things live to show that nothing is lost.

## What's in here

| File | Does | Step |
|---|---|---|
| `config.py` | Broker addresses, topic and group names, colors | 1 |
| `setup_topics.py` | Creates the `purchase-orders` topic (3 partitions, RF 3, `min.insync.replicas=2`) | 1 |
| `producer.py` | Simulates purchase orders | 2 |
| `notification.py` | Consumer group `notifications` (run 1–3 copies) | 3 |
| `analytics.py` | Consumer group `analytics`, live totals | 4 |
| `dashboard.py` | Brokers, leaders, ISR, lag | 5 |
| `start-demo.sh`, `replay.sh` | tmux layout, replay | 6 |
| `DEMO_SCRIPT.md` | What to do and say on stage | 7 |

## One-time setup

**1. Python 3.10 virtualenv** (uses the pyenv-built 3.10; your system Python 3.14 may not have `confluent-kafka` wheels yet):
```bash
cd ~/Desktop/Kafka/demo
~/.pyenv/versions/3.10.14/bin/python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**2. tmux** (needed from step 6):
```bash
brew install tmux
```

## Start the cluster and create the topic

```bash
cd ~/Desktop/Kafka
docker compose up -d
docker compose ps
```
Wait ~10 seconds for the 3 brokers to elect a controller, then:
```bash
cd ~/Desktop/Kafka/demo
source .venv/bin/activate
python setup_topics.py
```

Expected output:
```
Created topic purchase-orders
Brokers in cluster: B1, B2, B3
              Topic: purchase-orders
┏━━━━━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━┓
┃ Partition ┃ Leader ┃ Replicas   ┃ ISR        ┃
┡━━━━━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━┩
│ P0        │ B2     │ B2, B3, B1 │ B2, B3, B1 │
│ P1        │ B3     │ B3, B1, B2 │ B3, B1, B2 │
│ P2        │ B1     │ B1, B2, B3 │ B1, B2, B3 │
└───────────┴────────┴────────────┴────────────┘
```
(Which broker leads which partition may differ. What matters: 3 partitions, 3 replicas each, leaders spread out, full ISR.)

Run it again: it says the topic already exists and just shows the table.

## Reset between rehearsals

```bash
python setup_topics.py --reset
```
Deletes the topic and the `notifications` / `analytics` consumer groups, then creates the topic fresh. Stop all demo consumers first: Kafka won't delete a group that still has members.

## Stop everything

```bash
cd ~/Desktop/Kafka
docker compose down -v
```

## Troubleshooting

| Problem | Fix |
|---|---|
| `failed to connect to the docker API ... is the daemon running` | Docker Desktop isn't running: `open -a Docker`, wait for the whale icon to settle, then `docker compose up -d` again |
| `Can't reach Kafka` | `docker compose up -d` in `~/Desktop/Kafka`, wait 10 s. Check `docker compose ps` shows 3 running containers |
| `Found 1 broker(s), need 3` | Brokers still starting; wait and retry. Check `docker compose ps` |
| `pip install` fails building `confluent-kafka` | You're on the wrong Python. Recreate `.venv` with the 3.10 command above |
| `Skipped consumer group ...: group is not empty` | Stop the consumers using that group, then run `--reset` again |
