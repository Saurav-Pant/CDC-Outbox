#!/bin/bash

echo "Creating environment files..."

# CDC Service .env
cat > .env << EOF
DB_HOST=localhost
DB_PORT=5433
DB_USER=postgres
DB_PASSWORD=postgres
DB_NAME=ordersdb
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC=orders
EOF
echo "Created .env (CDC Service)"

# Orders Service .env
cat > orders-service/.env << EOF
DB_HOST=localhost
DB_PORT=5433
DB_USER=postgres
DB_PASSWORD=postgres
DB_NAME=ordersdb
SERVER_PORT=8080
EOF
echo "Created orders-service/.env"

# Notifications Service .env
cat > notifications-service/.env << EOF
DB_HOST=localhost
DB_PORT=5433
DB_USER=postgres
DB_PASSWORD=postgres
DB_NAME=notificationsdb
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC=orders
KAFKA_GROUP_ID=notifications-service
EOF
echo "Created notifications-service/.env"

echo ""
echo "All environment files created successfully!"
