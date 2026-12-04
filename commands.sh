#!/usr/bin/env bash
# Run commands separately in respective terminals, after installing versions in README.
# Kafka setup (once; replace KAFKA_HOME with actual directory):
# "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)" -c "$KAFKA_HOME/config/kraft/server.properties"
# "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_HOME/config/kraft/server.properties"
# "$KAFKA_HOME/bin/kafka-topics.sh" --create --if-not-exists --topic tube-arrivals --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
# "$KAFKA_HOME/bin/kafka-console-consumer.sh" --topic tube-arrivals --bootstrap-server localhost:9092 --from-beginning
set -euo pipefail
cd "$(dirname "$0")"
exec spark-submit --master 'local[*]' --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 tube_stream.py --checkpoint ./checkpoints/tube19-v2 --offsets earliest
