#!/bin/bash

DB_USER="${DB_USER:-postgres}"
DB_PASSWORD="${DB_PASSWORD:-postgres}"
DB_HOST="${DB_HOST:-localhost}"
DB_PORT="${DB_PORT:-5433}"

echo "Creating databases..."

PGPASSWORD=$DB_PASSWORD psql -h $DB_HOST -p $DB_PORT -U $DB_USER -d postgres <<EOF
CREATE DATABASE ordersdb;
CREATE DATABASE notificationsdb;
EOF

if [ $? -eq 0 ]; then
    echo "Databases created successfully!"
    echo "   - ordersdb (Orders Service: orders, orders_outbox)"
    echo "   - notificationsdb (Notifications Service: notifications)"
else
    echo "Failed to create databases"
    exit 1
fi
