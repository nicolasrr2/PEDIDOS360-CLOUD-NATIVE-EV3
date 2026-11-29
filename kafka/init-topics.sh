#!/usr/bin/env bash
set -euo pipefail

bootstrap="kafka1:29092,kafka2:29092,kafka3:29092"

create_topic() {
  local name="$1"
  local retention="$2"

  kafka-topics --bootstrap-server "$bootstrap" --create --if-not-exists \
    --topic "$name" --partitions 3 --replication-factor 3
  kafka-configs --bootstrap-server "$bootstrap" --alter \
    --entity-type topics --entity-name "$name" \
    --add-config "min.insync.replicas=2,cleanup.policy=delete,retention.ms=$retention"
}

create_topic pedidos360.solicitudes.events 2592000000
create_topic pedidos360.solicitudes.analytics 604800000
create_topic pedidos360.solicitudes.events.DLT 2592000000
create_topic pedidos360.solicitudes.analytics.DLT 2592000000
