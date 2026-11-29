# Pedidos360 EV3 - Bloque Kafka

Este bloque agrega el flujo Kafka de solicitudes sin activar Kafka por defecto en los despliegues EV2. Mantiene ZooKeeper, los tres brokers, Kafka UI y RabbitMQ; no modifica los microservicios de notificaciones, documentos ni Rabbit Admin.

## Arquitectura del flujo

```text
backend --pedidos360.solicitudes.events--> analytics-service
                                                |
                                                +--pedidos360.solicitudes.analytics--> metrics-service
```

El backend publica `SOLICITUD_CREATED`, `SOLICITUD_APPROVED` y `SOLICITUD_REJECTED` mediante un DTO versionado que contiene `eventId`, `solicitudId`, tipo/estado, fechas y `schemaVersion`. No incluye email, sujeto Cognito, motivo ni comentario del aprobador. La clave Kafka es el ID de solicitud.

`analytics-service` valida y transforma cada evento en una duración derivada en días, preservando `sourceEventId`; `metrics-service` almacena el resultado y expone `/api/metrics` y `/api/metrics/requests/{solicitudId}`. Los grupos `pedidos360-analytics` y `pedidos360-metrics` son independientes: ambos reciben su propio flujo, sin competir por los mismos eventos entre servicios.

## Tópicos declarados

`kafka/init-topics.sh`, ejecutado por `kafka-topics-init` en `kafka/docker-compose.yml`, es la definición reproducible. Utiliza `--if-not-exists` y reaplica de forma idempotente la configuración sin borrar mensajes.

| Tópico | Particiones | RF | min ISR | Retención | Uso |
| --- | ---: | ---: | ---: | ---: | --- |
| `pedidos360.solicitudes.events` | 3 | 3 | 2 | 30 días | Eventos de dominio |
| `pedidos360.solicitudes.analytics` | 3 | 3 | 2 | 7 días | Resultados analíticos |
| `pedidos360.solicitudes.events.DLT` | 3 | 3 | 2 | 30 días | Cuarentena técnica de eventos inválidos |
| `pedidos360.solicitudes.analytics.DLT` | 3 | 3 | 2 | 30 días | Cuarentena técnica de eventos analíticos inválidos |

Todos usan `cleanup.policy=delete`; `auto.create.topics.enable=false` se conserva. No se crean otros tópicos de negocio. La inicialización se puede repetir con:

```powershell
docker compose -f kafka\docker-compose.yml run --rm kafka-topics-init
```

Comprobar configuración y asignación reales:

```powershell
docker exec pedidos360-kafka-1 kafka-topics --bootstrap-server kafka1:29092 --describe
docker exec pedidos360-kafka-1 kafka-configs --bootstrap-server kafka1:29092 --describe --entity-type topics --entity-name pedidos360.solicitudes.events
docker exec pedidos360-kafka-1 kafka-configs --bootstrap-server kafka1:29092 --describe --entity-type topics --entity-name pedidos360.solicitudes.analytics
```

## Inicio local

Requisitos: Java 17, Maven 3.9+, Docker Compose y los puertos Kafka 9092-9094 disponibles.

```powershell
docker compose -f kafka\docker-compose.yml up -d
docker compose -f kafka\docker-compose.yml --profile apps up -d --build --scale analytics-service=2 analytics-service metrics-service
```

El perfil `apps` permite conservar EV2 sin los consumidores Kafka. El `--scale` ejecuta dos instancias del mismo grupo de analítica; para una sola instancia, omita `--scale`. Métricas está disponible en `http://localhost:8085/api/metrics`; Kafka UI permanece en `http://localhost:8088`.

Para activar la publicación Kafka del backend desde PowerShell:

```powershell
$env:KAFKA_ENABLED = "true"
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
Set-Location backend
mvn spring-boot:run
```

Si `KAFKA_ENABLED` no se define, el backend no registra el publicador Kafka y conserva su configuración/flujo EV2. Dentro de Docker se usan `kafka1:29092,kafka2:29092,kafka3:29092`.

## Entrega, reintentos y deduplicación

- Los productores usan claves String, JSON sin type headers, `acks=all`, idempotencia y reintentos limitados.
- Los consumidores desactivan auto-commit y usan `ack-mode=record`: un offset avanza después del procesamiento correcto o de una publicación comprobada en DLT.
- `ErrorHandlingDeserializer` permite enviar JSON ilegible a la DLT. Los payloads inválidos y tipos/estados desconocidos no se reintentan; los errores recuperables reintentan hasta tres veces con backoff exponencial y luego van a la DLT.
- Los logs registran topic, partición, offset, eventId (cuando se pudo deserializar) y causa.
- `analytics-service` conserva IDs ya publicados en memoria durante la vida de cada instancia. `eventId` analítico es determinista a partir del `sourceEventId`, por lo que una repetición puede producir un registro repetido en el tópico, pero mantiene la misma identidad.
- `metrics-service` tiene una restricción única por `sourceEventId`; su H2 está respaldada por el volumen `metrics-data`, así que evita duplicar métricas tras rebalanceos y reinicios mientras se conserve ese volumen. El servicio de métricas se ejecuta como una instancia; H2 local no está diseñado como base compartida para escalar sus escritores.

La publicación del backend se registra con `@TransactionalEventListener(AFTER_COMMIT)`: Kafka no se publica antes de confirmar la transacción de la solicitud. Esto no es una transacción distribuida ni un outbox: una caída después del commit y antes de confirmar Kafka puede dejar la solicitud persistida sin el evento Kafka. La publicación RabbitMQ preexistente se conserva y actualmente ocurre dentro del flujo transaccional anterior al commit. No se afirma atomicidad entre PostgreSQL, RabbitMQ y Kafka ni entrega exactly-once.

## Grupos y administración pendiente

Consultar las asignaciones del grupo de analítica:

```powershell
docker exec pedidos360-kafka-1 kafka-consumer-groups --bootstrap-server kafka1:29092 --describe --group pedidos360-analytics
docker exec pedidos360-kafka-1 kafka-consumer-groups --bootstrap-server kafka1:29092 --describe --group pedidos360-metrics
```

Se puede detener y restaurar una instancia concreta de `analytics-service` para observar el rebalanceo sin intervenir RabbitMQ:

```powershell
docker ps --filter name=analytics-service
docker stop <nombre-exacto-de-la-instancia>
docker compose -f kafka\docker-compose.yml --profile apps up -d --scale analytics-service=2 analytics-service
```

El administrador Kafka del bloque R3 y la administración REST de tópicos/grupos R9 quedan fuera de este bloque, según el alcance EV3 indicado.

## Kafka Admin (Bloque 003)

El microservicio `kafka-admin-service` expone operaciones locales de laboratorio en `127.0.0.1:8086` y forma parte del perfil Compose `apps`. No se publica en Internet.

Endpoints:

```text
GET    /admin/cluster
GET    /admin/topics
GET    /admin/topics/{name}
POST   /admin/topics
PUT    /admin/topics/{name}/config
PUT    /admin/topics/{name}/partitions
DELETE /admin/topics/{name}
GET    /admin/groups
GET    /admin/groups/{groupId}
GET    /admin/groups/{groupId}/offsets
PUT    /admin/groups/{groupId}/offsets
DELETE /admin/groups/{groupId}
```

Levantar y probar:

```powershell
docker compose -f kafka/docker-compose.yml --profile apps up -d --build kafka-admin-service
.\kafka\admin-e2e.ps1
```

Protecciones:

- Solo topics cuyo nombre empieza por `ev3-admin-test-` pueden eliminarse.
- Los topics esenciales de Pedidos360 y sus DLT no pueden reemplazarse ni modificarse/eliminarse desde este API.
- Solo grupos cuyo nombre empieza por `ev3-admin-test-group-*` permiten modificar offsets o eliminarse.
- Offset y eliminación de grupos activos quedan bloqueados con HTTP 409.
- Replicacion maxima 3, particiones solo crecientes y configuraciones limitadas a retention, cleanup policy y min ISR.
