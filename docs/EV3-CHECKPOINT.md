# Pedidos360 EV3 - Checkpoint 001

Fecha: 29-11-2026

## Estado de la jornada

Se cerró la jornada sin declarar esta versión como entrega final. La rama `ev3-kafka` conserva los avances EV2 y contiene los bloques 001, 002 y 003. El desarrollo se retoma el 30-11-2026.

## Arquitectura actual

- ZooKeeper + tres brokers Confluent Kafka.
- Kafka UI local en `127.0.0.1:8088`.
- Tópicos de solicitudes y analítica con tres particiones, RF=3, min ISR=2 y DLT técnicas.
- Backend Spring Boot publica eventos de solicitudes después del commit.
- Analytics consume solicitudes y deriva eventos analíticos.
- Metrics consume eventos derivados y mantiene métricas persistentes H2 con volumen Docker.
- Kafka Admin expone administración local en `127.0.0.1:8086`.
- RabbitMQ EV2 permanece con tres nodos saludables.

## Archivos principales

- `kafka/docker-compose.yml`
- `kafka/init-topics.sh`
- `kafka/admin-e2e.ps1`
- `backend/src/main/java/.../service/SolicitudService.java`
- `microservices/analytics-service/`
- `microservices/metrics-service/`
- `microservices/kafka-admin-service/`
- `docs/EV3-KAFKA.md`
- `docs/EV3-EVIDENCIAS.md`
- `.gitattributes`

## Pruebas realizadas

- 41 pruebas Java reportadas: backend, Documentos, Notificaciones, Rabbit Admin, Analytics, Metrics y Kafka Admin.
- 8 pruebas Angular ChromeHeadless aprobadas.
- Angular build aprobado.
- Kafka Admin E2E real aprobó creación, inspección, configuración, aumento de particiones, errores 409 y ciclo completo de grupo temporal.
- Prueba real Java de creación temporal y limpieza aprobada.
- Rebalanceo Analytics, caída/restauración de broker Kafka e ISR 1,2,3 evidenciados.
- RabbitMQ conservado en tres nodos healthy.
- AWS no fue desplegado ni modificado.

## Rúbrica

| Indicador | Ponderación |
|---|---:|
| R1 - Configuración completa cliente Kafka | 12% |
| R2 - Productores y consumidores ambos tópicos con DTO | 12% |
| R3 - Microservicio administrador Kafka | 6% |
| R4 - Productores, DTO y serializers | 14% |
| R5 - Consumidores con lógica separada | 14% |
| R6 - Validación, logging y reintentos | 12% |
| R7 - Retención, cleanup, particiones y replicación | 12% |
| R8 - Consumer groups, balanceo y resiliencia | 12% |
| R9 - Administración avanzada | 6% |

## Pendientes para el 30-11-2026

- Bloque 004 de cierre funcional.
- Pruebas reales de creación, aprobación y rechazo.
- Integración simultánea Kafka y RabbitMQ.
- Validación PostgreSQL, Cognito, JWT y AWS.
- Pruebas restantes de errores y persistencia.
- Auditoría de vulnerabilidades npm.
- Auditoría definitiva de pauta y rúbrica.
- Presentación y defensa.

## Limitaciones

No existe transacción distribuida ni outbox. RabbitMQ conserva su publicación EV2 y Kafka publica posteriormente al commit. No se afirma entrega Exactly Once ni garantías infalibles.

## Estado de servicios

Mantener ZooKeeper, tres brokers, Kafka UI, Analytics, Metrics, Kafka Admin y tres nodos RabbitMQ operativos. No detener CuidartePlus ni modificar AWS.

## Comandos para reanudar

```powershell
Set-Location C:\Users\katya\Evaluacion-Parcial-3-CLOUD-NATIVE
git switch ev3-kafka
docker compose -f kafka/docker-compose.yml --profile apps up -d
docker compose -f kafka/docker-compose.yml ps
.\kafka\admin-e2e.ps1
```
