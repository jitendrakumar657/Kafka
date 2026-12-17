import argparse
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from rich.console import Console
from rich.table import Table

import config

console = Console()


def build_admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": config.BOOTSTRAP_SERVERS, "log_level": 0})


def get_broker_ids(admin: AdminClient) -> list:
    metadata = admin.list_topics(timeout=10)
    return sorted(metadata.brokers)


def topic_exists(admin: AdminClient, topic: str) -> bool:
    metadata = admin.list_topics(timeout=10)
    return topic in metadata.topics


def delete_topic(admin: AdminClient, topic: str) -> None:
    futures = admin.delete_topics([topic], operation_timeout=30)
    futures[topic].result()
    still_exists = True
    while still_exists:
        time.sleep(0.5)
        still_exists = topic_exists(admin, topic)
    console.print(f"[yellow]Deleted topic {topic}[/]")


def delete_consumer_groups(admin: AdminClient) -> None:
    futures = admin.delete_consumer_groups(list(config.CONSUMER_GROUPS))
    for group, future in futures.items():
        try:
            future.result()
            console.print(f"[yellow]Deleted consumer group {group}[/]")
        except KafkaException as error:
            console.print(f"[dim]Skipped consumer group {group}: {error.args[0].str()}[/]")


def create_topic(admin: AdminClient, topic: str) -> None:
    new_topic = NewTopic(
        topic,
        num_partitions=config.PARTITIONS,
        replication_factor=config.REPLICATION_FACTOR,
        config={"min.insync.replicas": str(config.MIN_INSYNC_REPLICAS)},
    )
    futures = admin.create_topics([new_topic], operation_timeout=30)
    futures[topic].result()
    console.print(f"[green]Created topic {topic}[/]")


def wait_for_leaders(admin: AdminClient, topic: str) -> None:
    leaders_ready = False
    while not leaders_ready:
        time.sleep(0.5)
        partitions = admin.list_topics(topic=topic, timeout=10).topics[topic].partitions
        leaders = [partition.leader for partition in partitions.values()]
        leaders_ready = len(leaders) == config.PARTITIONS and min(leaders) >= 0


def describe_topic(admin: AdminClient, topic: str) -> None:
    metadata = admin.list_topics(topic=topic, timeout=10)
    partitions = metadata.topics[topic].partitions

    table = Table(title=f"Topic: {topic}")
    table.add_column("Partition")
    table.add_column("Leader")
    table.add_column("Replicas")
    table.add_column("ISR")
    for partition_id in sorted(partitions):
        partition = partitions[partition_id]
        color = config.PARTITION_COLORS.get(partition_id, "white")
        table.add_row(
            f"[{color}]P{partition_id}[/]",
            f"B{partition.leader}",
            ", ".join(f"B{broker}" for broker in partition.replicas),
            ", ".join(f"B{broker}" for broker in partition.isrs),
        )

    console.print(f"Brokers in cluster: {', '.join(f'B{broker}' for broker in sorted(metadata.brokers))}")
    console.print(table)


def main() -> None:
    parser = argparse.ArgumentParser(description="Create the purchase-orders topic for the demo.")
    parser.add_argument(
        "--reset",
        action="store_true",
        help="delete the topic and the demo consumer groups first, for a clean rehearsal",
    )
    args = parser.parse_args()

    admin = build_admin()
    try:
        broker_ids = get_broker_ids(admin)
    except KafkaException:
        console.print("[red]Can't reach Kafka. Start the cluster first: cd ~/Desktop/Kafka && docker compose up -d[/]")
        raise SystemExit(1)

    enough_brokers = len(broker_ids) >= config.REPLICATION_FACTOR
    if not enough_brokers:
        console.print(
            f"[red]Found {len(broker_ids)} broker(s), need {config.REPLICATION_FACTOR}. "
            "Wait a few seconds after docker compose up and try again.[/]"
        )
        raise SystemExit(1)

    exists = topic_exists(admin, config.TOPIC)
    if args.reset:
        if exists:
            delete_topic(admin, config.TOPIC)
        delete_consumer_groups(admin)
        exists = False

    if exists:
        console.print(f"[dim]Topic {config.TOPIC} already exists, leaving it as it is.[/]")
    else:
        create_topic(admin, config.TOPIC)
        wait_for_leaders(admin, config.TOPIC)

    describe_topic(admin, config.TOPIC)


if __name__ == "__main__":
    main()
