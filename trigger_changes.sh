#!/bin/bash
echo "Pre-creating Kafka topic 'cdc_events' if it doesn't exist..."
docker exec -i gocdc_kafka /opt/kafka/bin/kafka-topics.sh --create --topic cdc_events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 2>/dev/null || true

echo "Initializing/Checking PostgreSQL Schema..."
docker exec -i gocdc_postgres psql -U postgres -d postgres < init.sql

sleep 2

echo "Inserting a new user into PostgreSQL..."
docker exec -i gocdc_postgres psql -U postgres -d postgres -c "INSERT INTO users (name, email) VALUES ('Alice Smith', 'alice@example.com');"

sleep 2

echo "Updating the user's email..."
docker exec -i gocdc_postgres psql -U postgres -d postgres -c "UPDATE users SET email = 'alice.smith@example.com' WHERE name = 'Alice Smith';"

sleep 2

echo "Deleting the user..."
docker exec -i gocdc_postgres psql -U postgres -d postgres -c "DELETE FROM users WHERE name = 'Alice Smith';"
