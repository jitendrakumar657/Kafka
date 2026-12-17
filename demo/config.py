BOOTSTRAP_SERVERS = "localhost:29092,localhost:39092,localhost:49092"

TOPIC = "purchase-orders"
PARTITIONS = 3
REPLICATION_FACTOR = 3
MIN_INSYNC_REPLICAS = 2

NOTIFICATION_GROUP = "notifications"
ANALYTICS_GROUP = "analytics"
CONSUMER_GROUPS = (NOTIFICATION_GROUP, ANALYTICS_GROUP)

PO_STATUSES = ("created", "approved", "delivered")

PARTITION_COLORS = {0: "cyan", 1: "magenta", 2: "green"}
