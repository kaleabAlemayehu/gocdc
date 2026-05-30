#!/bin/bash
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
