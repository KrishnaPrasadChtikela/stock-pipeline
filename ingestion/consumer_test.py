"""
╔══════════════════════════════════════════════════════════════╗
║  VERIFICATION TOOL — Kafka Consumer (for testing only)       ║
║                                                              ║
║  This is NOT part of the production pipeline.               ║
║  Run it in a second terminal while producer.py is running   ║
║  to confirm that messages are flowing through Kafka.         ║
║                                                              ║
║  Kafka concepts you will see here:                           ║
║    • Consumer     — the thing that READS messages            ║
║    • Consumer group — a named group of consumers.            ║
║                       Kafka tracks which messages each       ║
║                       group has already read (the "offset"). ║
║    • Offset       — position of the last-read message        ║
║                     per partition.                           ║
║    • auto_offset_reset='earliest' — start reading from the  ║
║      beginning of the topic (useful for testing).            ║
║      Use 'latest' to only see new messages.                  ║
╚══════════════════════════════════════════════════════════════╝

Usage (in a second terminal):
    python consumer_test.py

You should see each JSON message the producer sends, printed to the
terminal within a second or two of it being published.
"""

import json
import logging

from kafka import KafkaConsumer

# ─────────────────────────────────────────────────────────────
#  CONFIGURATION  (must match what the producer uses)
# ─────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "stock-prices-raw"

# A consumer group name.  Choose anything — Kafka uses it to
# track how far this consumer has read through the topic.
CONSUMER_GROUP = "stock-debug-consumer"

# ─────────────────────────────────────────────────────────────
#  LOGGING
# ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


def run():
    """
    Connect to Kafka, subscribe to the raw topic, and print every
    message that arrives.  Ctrl+C to stop.

    KafkaConsumer key settings:
      bootstrap_servers   — broker address (same as producer)
      group_id            — identifies this consumer's read position
      auto_offset_reset   — 'earliest' = replay all existing messages
                            'latest'   = only new messages from now
      value_deserializer  — inverse of the producer's value_serializer:
                            bytes → JSON string → Python dict
      enable_auto_commit  — True means Kafka automatically saves your
                            offset every 5 s.  Fine for testing.
    """
    log.info("Connecting to Kafka at %s ...", KAFKA_BOOTSTRAP_SERVERS)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        enable_auto_commit=True,
    )

    log.info("Subscribed to topic: %s", KAFKA_TOPIC)
    log.info("Waiting for messages... (Ctrl+C to stop)\n")

    # ── Print a header row ──────────────────────────────────────
    print(f"{'#':<5} {'SYMBOL':<8} {'PRICE':>10} {'VOLUME':>12}  EVENT TIME")
    print("─" * 65)

    message_count = 0

    try:
        # consumer is iterable — each iteration blocks until a new message
        # arrives, then yields it as a ConsumerRecord object.
        for record in consumer:
            message_count += 1
            msg = record.value          # already a dict (deserialised above)

            print(
                f"{message_count:<5} "
                f"{msg['symbol']:<8} "
                f"${msg['price']:>9.2f} "
                f"{msg['volume']:>12,}  "
                f"{msg['event_time']}"
            )

            # Every 10 messages print a reminder about where to look in Kafka-UI
            if message_count % 10 == 0:
                print(
                    f"\n  ↳ {message_count} messages received."
                    f"  Check http://localhost:8080 → Topics → {KAFKA_TOPIC}\n"
                )

    except KeyboardInterrupt:
        log.info("\nCtrl+C received — closing consumer.")
    finally:
        consumer.close()
        log.info("Consumer closed.  Total messages received: %d", message_count)


if __name__ == "__main__":
    run()
