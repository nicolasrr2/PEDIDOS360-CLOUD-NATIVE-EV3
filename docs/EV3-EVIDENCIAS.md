# Pedidos360 EV3 - Evidencias consolidadas

## Resultado global

Bloque 002 completo en sus alcances implementados y Bloque 003 implementado para administración Kafka. Esta matriz describe evidencia real, no una afirmación automática de cobertura.

## Matriz oficial

| Indicador | Ponderación | Evidencia principal | Estado |
|---|---:|---|---|
| R1 - Configuracion completa cliente Kafka | 12% | Spring Kafka backend/analytics/metrics/admin, application.yml, propiedades tipadas y variables de entorno | Evidenciado |
| R2 - Productores y consumidores ambos topicos con DTO | 12% | DTO versionados, publisher post-commit, listeners en Analytics/Metrics | Evidenciado |
| R3 - Microservicio administrador Kafka | 6% | microservices/kafka-admin-service, puerto 127.0.0.1:8086, Docker Compose profile apps | Evidenciado |
| R4 - Productores, DTO y serializers | 14% | JsonSerializer, String key, validacion DTO, idempotencia y acks=all | Evidenciado |
| R5 - Consumidores con logica separada | 14% | AnalyticsProcessor, AnalyticsPublisher, MetricsService y consumidores separados | Evidenciado |
| R6 - Validacion, logging y reintentos | 12% | ErrorHandlingDeserializer, backoff, DLT, logging topic/partition/offset/eventId | Evidenciado |
| R7 - Retencion, cleanup, particiones y replicacion | 12% | Script declarativo, RF=3, min ISR=2, retenciones efectivas 30/7 dias | Evidenciado |
| R8 - Consumer groups, balanceo y resiliencia | 12% | Dos instancias Analytics, rebalanceo, falla/restauracion broker 3 e ISR=1,2,3 | Evidenciado |
| R9 - Administracion de topicos y grupos | 6% | Endpoints REST AdminClient, operaciones reales, script admin-e2e.ps1 | Evidenciado |

## Requisitos generales de pauta

- Frontend Angular: compilado y 8/8 pruebas ChromeHeadless aprobadas.
- Backend Java Spring Boot 17: backend y seis microservicios existentes/nuevos compilan con clean verify.
- PostgreSQL cloud: conservado en el alcance EV2; AWS/PostgreSQL cloud no disponible en esta ejecucion local.
- IDaaS/JWT: Cognito/JWT conservados; validacion local de pruebas.
- RabbitMQ: Compose y tres nodos con productores, consumidores, DLQ/Admin conservados.
- Kafka: ZooKeeper, tres brokers, Kafka UI y topicos persistentes operativos.
- GitHub: cambios locales sin push ni commit; rama ev3-kafka conservada.
- .gitignore/.gitattributes: scripts Bash con EOL LF.

## Evidencias Kafka Admin

Comandos y resultados reales:

- GET /admin/cluster: HTTP 200, clusterId 8iXdl0fgR0-E-OzPFn0QCA y tres brokers.
- POST topic temporal: creado con RF=3 y una particion.
- GET topic temporal: particiones/lideres/replicas/ISR devueltos por AdminClient.
- PUT config: retention.ms 120000, cleanup.policy delete y min ISR 2 efectivos por kafka-configs.
- PUT partitions: aumento de 1 a 2 confirmado por kafka-topics.
- POST duplicado: HTTP 409.
- DELETE topic esencial: HTTP 409.
- GET /admin/groups y /offsets: estado miembros, offsets y lag reales.
- PUT offsets grupo activo: HTTP 409.
- PUT offsets grupo temporal inactivo: HTTP 200; CLI confirmó offset 0 y offset 0 para la partición modificada.
- DELETE grupo/topic temporales: HTTP 204/200 y limpieza verificada.

El script reproducible es [kafka/admin-e2e.ps1](../kafka/admin-e2e.ps1).

## Bloque 002 cerrado

- Payload JSON invalido publicado a la DLT de eventos.
- Evento valido posterior procesado y mensaje duplicado omitido.
- Metrics resultó HTTP 200 con una métrica para el primer evento sintético y dos métricas acumuladas tras la prueba de broker.
- La deduplicacion de Metrics usa sourceEventId persistente en H2 con clave unica y volumen Docker.
- Analytics usa deduplicacion en memoria por instancia; no garantiza deduplicacion persistente global ni Exactly Once.
- No existe transaccion distribuida ni outbox. RabbitMQ conserva su flujo preexistente; Kafka se publica despues del commit mediante ApplicationEvent.

## Limpieza y seguridad

El API Kafka Admin escucha exclusivamente en 127.0.0.1:8086. Solo elimina topics temporales ev3-admin-test-* y grupos temporales ev3-admin-test-group-*; bloquea topics esenciales, grupos Pedidos360 y offsets/grupos activos. No expone credenciales.
