#!/usr/bin/env bash
set -euo pipefail
boot=broker1:9092,broker2:9092,broker3:9092
acl() {
    docker compose exec -T broker1 /opt/kafka/bin/kafka-acls.sh \
        --bootstrap-server "$boot" --command-config /clients/admin.properties "$@"
}
acl --add --allow-principal User:producer-app --operation Write --topic orders
acl --add --allow-principal User:analyst --operation Read --topic orders
acl --add --allow-principal User:analyst --operation Read --group analytics-demo
acl --list
