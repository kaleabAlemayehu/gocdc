#!/bin/bash
echo "Starting Kafka console consumer for topic 'cdc_events'..."
docker exec -it gocdc_kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic cdc_events --from-beginning
