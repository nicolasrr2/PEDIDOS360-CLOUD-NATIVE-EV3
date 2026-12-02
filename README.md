# Pedidos360 — DSY1107 EV3

Pedidos360 es una aplicación cloud-native para crear, consultar y resolver solicitudes. EV3 conserva la aplicación funcional de EV2 (Angular, Spring Boot, PostgreSQL, Cognito/JWT y RabbitMQ) e incorpora un flujo Kafka opcional, de ejecución local. El detalle de sus topics, consumers, administración y rúbrica está en [README-EV3.md](README-EV3.md).

## Estado de implementación

- **Local:** backend y microservicios Java, frontend Angular, PostgreSQL, clúster RabbitMQ y plataforma Kafka EV3.
- **AWS:** despliegue base aplicado en la cuenta autorizada `370935937254`, región `us-east-1`: Cognito, API Gateway, ALB interno, ECS, RDS privado, RabbitMQ y Amplify están activos. La ruta web carga y Cognito Hosted UI abre; la prueba de negocio con usuarios reales y persistencia RDS aún está pendiente.
- **Versión cloud:** los task definitions usan las cuatro imágenes ECR fijadas por digest, construidas desde `8370645abd3afd36ea0444c36275dc354b758e12`; no representan automáticamente el código EV3 local actual.
- **Kafka cloud:** no se despliega. El productor del backend está desactivado por defecto (`KAFKA_ENABLED=false`).
- No se ha implementado outbox ni transacción distribuida entre PostgreSQL, RabbitMQ y Kafka.

## Arquitectura

```text
Navegador Angular
    | OAuth2 Authorization Code + PKCE
    v
Amazon Cognito (grupos/scopes) -- JWT Bearer
    |
    v
API Gateway HTTP (JWT authorizer y scopes)
    |
    v
ALB interno / VPC Link
    |
    v
Spring Boot backend --- PostgreSQL
    |
    +-- RabbitMQ topic exchange
    |      +-- notificaciones.queue --> Notificaciones Service
    |      +-- documentos.queue ------> Documentos Service
    |      +-- DLX --> DLQ de cada consumer
    |
    +-- Kafka opcional, después del commit (solo local EV3)
           --> Analytics --> Metrics

Rabbit Admin: API administrativa independiente de RabbitMQ
Kafka Admin: API administrativa local de los brokers EV3
```

La arquitectura cloud del diagrama corresponde a los recursos desplegados y verificados; las pruebas funcionales con usuarios Cognito siguen pendientes. El flujo Kafka y sus garantías se describen en [README-EV3.md](README-EV3.md) y permanece local.

## Tecnologías y componentes

| Componente | Tecnología / función |
|---|---|
| Frontend | Angular 20, TypeScript, RxJS; vistas de solicitante y aprobador |
| Backend | Java 17, Spring Boot 3.3.5, Spring MVC, JPA, Validation y Spring Security Resource Server |
| Persistencia | PostgreSQL 16 en desarrollo local; RDS privado está declarado, pero no desplegado |
| Identidad | Amazon Cognito, OAuth2 PKCE, grupos `solicitantes`/`aprobadores` y scopes |
| Mensajería EV2 | RabbitMQ 4, tres nodos Docker Compose, exchanges, colas quorum, ACK manual y DLQ |
| Mensajería EV3 | Apache Kafka con ZooKeeper, tres brokers, Kafka UI, Analytics, Metrics y Kafka Admin; solo local |
| Infraestructura | Terraform aislado en `terraform/recovery-block008`; state local no versionado |
| CI/CD | GitHub Actions; workflows de despliegue frontend/backend son manuales |

### Microservicios

- **Notificaciones Service:** consume eventos de solicitud desde RabbitMQ.
- **Documentos Service:** consume aprobaciones y genera documentos.
- **Rabbit Admin:** administra recursos RabbitMQ mediante REST.
- **Analytics Service:** consume eventos Kafka y publica eventos analíticos.
- **Metrics Service:** consume eventos analíticos y persiste métricas en H2 local.
- **Kafka Admin:** administra topics y consumer groups del clúster local.

Los cuatro servicios Kafka están descritos y probados en [README-EV3.md](README-EV3.md); no se incluyen en el despliegue AWS preparado.

## Seguridad, identidad y autorización

La SPA usa Cognito con OAuth2 Authorization Code + PKCE; no debe contener un client secret. El API Gateway y el backend validan JWT/issuer y scopes. El backend aplica roles derivados de `cognito:groups` junto con scopes por operación:

| Grupo | Scopes | Acceso |
|---|---|---|
| `solicitantes` | `solicitudes/read`, `solicitudes/write` | Consultar solicitudes propias, crear, actualizar y eliminar |
| `aprobadores` | `solicitudes/read`, `solicitudes/approve` | Consultar pendientes y decidir solicitudes |

No se deben desactivar filtros JWT/autorización para pruebas. Los scripts locales de negocio usan JWT RS256 y JWKS efímeros de laboratorio: no son Cognito ni una prueba de login cloud. No versionar `rabbitmq/.env`, credenciales, tokens, state Terraform ni configuración privada.

## API y endpoints

### Backend de solicitudes

Base local: `http://localhost:8080`. Todas las rutas de negocio requieren Bearer JWT y las condiciones de rol/scope indicadas.

| Método | Ruta | Acceso |
|---|---|---|
| `GET` | `/solicitudes/mias` | Solicitante: `SOLICITANTES` + `solicitudes/read` |
| `GET` | `/solicitudes/pendientes` | Aprobador: `APROBADORES` + `solicitudes/read` |
| `GET` | `/solicitudes/{id}` | `solicitudes/read`; la autorización del recurso se valida en servicio |
| `POST` | `/solicitudes` | Solicitante: `SOLICITANTES` + `solicitudes/write` |
| `PUT` | `/solicitudes/{id}` | Solicitante: `SOLICITANTES` + `solicitudes/write` |
| `DELETE` | `/solicitudes/{id}` | Solicitante: `SOLICITANTES` + `solicitudes/write` |
| `PATCH` | `/solicitudes/{id}/decision` | Aprobador: `APROBADORES` + `solicitudes/approve` |

### Servicios auxiliares

| Servicio | Base local | Rutas |
|---|---|---|
| Rabbit Admin | `http://localhost:8084` | `POST/PUT/DELETE /admin/queues`; `POST/PUT/DELETE /admin/exchanges`; `POST/DELETE /admin/bindings` |
| Metrics (Kafka EV3) | `http://localhost:8085` | `GET /api/metrics`; `GET /api/metrics/requests/{solicitudId}` |
| Kafka Admin (Kafka EV3) | `http://127.0.0.1:8086` | Ver rutas y límites de protección en [README-EV3.md](README-EV3.md) |
| Kafka UI | `http://127.0.0.1:8088` | Consola web local |
| RabbitMQ Management | `http://localhost:15672` | Consola del primer nodo; nodos 2 y 3 en puertos 15673 y 15674 |

Rabbit Admin y Kafka Admin son herramientas administrativas; manténgalas en redes locales/controladas. Kafka Admin está enlazado a loopback y no debe publicarse en Internet.

## Requisitos

- Git.
- JDK 17 y Maven 3.9 o posterior.
- Node.js 22 y npm.
- Docker Desktop con el plugin Docker Compose.
- Puertos locales disponibles según los servicios que se ejecuten: PostgreSQL 5432, RabbitMQ 5672–5674, Kafka 9092–9094 y consolas 8088/15672–15674.

## Instalación y ejecución local

Desde PowerShell, en la raíz del repositorio:

1. Levantar PostgreSQL y RabbitMQ:

```powershell
docker compose -f backend\docker-compose.yml up -d
if (-not (Test-Path rabbitmq\.env)) {
    Copy-Item rabbitmq\.env.example rabbitmq\.env
}
docker compose -f rabbitmq\docker-compose.yml up -d
```

`backend/docker-compose.yml` y los valores de `application.yml` incluyen credenciales de **desarrollo local solamente**. No reutilizarlas en cloud ni en producción. Si `rabbitmq/.env` ya existe, conservarlo; no sobrescribirlo ni publicarlo.

2. Ejecutar backend y consumidores RabbitMQ en terminales separadas:

```powershell
Set-Location backend
mvn spring-boot:run
```

```powershell
Set-Location microservices\notificaciones-service
mvn spring-boot:run
```

```powershell
Set-Location microservices\documentos-service
mvn spring-boot:run
```

```powershell
Set-Location microservices\rabbit-admin-service
mvn spring-boot:run
```

El backend usa PostgreSQL `localhost:5432` y las direcciones RabbitMQ locales del `application.yml`. Configure valores locales solo en su entorno de trabajo.

3. Configurar `frontend/public/config.json` con los valores públicos del entorno local (sin secretos ni tokens) y ejecutar Angular:

```powershell
Set-Location frontend
npm ci
npm start
```

La SPA queda en `http://localhost:4200/`. El `frontend/public/config.json` versionado apunta al entorno Amplify/Cognito desplegado; para ejecución local, cambiar `REDIRECT_URI` a `http://localhost:4200/` y `API_URL` a `http://localhost:8080` (o al entorno que se vaya a probar). Los identificadores y dominios Cognito son públicos; nunca añadir un client secret. Para incorporar Kafka, iniciar los servicios y consumers con el procedimiento de [README-EV3.md](README-EV3.md). No habilitar Kafka por defecto ni en el backend cloud.

## Pruebas y estado de QA

Resultados verificados al cierre local de EV3; esta consolidación documental no vuelve a ejecutar las suites:

- Java: **41 aprobadas, 0 fallidas, 0 omitidas**, en siete módulos.
- Angular: **8/8** ChromeHeadless; `npm run build` aprobado.
- Flujo local de negocio: creación y aprobación/rechazo con PostgreSQL, RabbitMQ y Kafka; detalles y correlaciones en [README-EV3.md](README-EV3.md).
- Resiliencia Kafka y Kafka Admin real: pruebas temporales/sintéticas y limpieza documentadas en [README-EV3.md](README-EV3.md).
- `npm audit` del cierre: 13 hallazgos de desarrollo (2 altos, 10 moderados, 1 bajo); `npm audit --omit=dev`: 0 vulnerabilidades de producción. No se usó `npm audit fix --force`. Estos resultados corresponden a la ejecución registrada, no a una nueva auditoría.

Comprobar todas las suites Java, ejecutando desde la raíz:

```powershell
$modules = @(
    "backend",
    "microservices\notificaciones-service",
    "microservices\documentos-service",
    "microservices\rabbit-admin-service",
    "microservices\analytics-service",
    "microservices\metrics-service",
    "microservices\kafka-admin-service"
)
foreach ($module in $modules) {
    Push-Location $module
    mvn -B clean verify
    $result = $LASTEXITCODE
    Pop-Location
    if ($result -ne 0) { throw "Maven verification failed: $module" }
}
```

Angular:

```powershell
Set-Location frontend
npm ci
npm run build
npm test -- --watch=false --browsers=ChromeHeadless
```

Pruebas reproducibles de integración:

```powershell
Set-Location (git rev-parse --show-toplevel)
.\kafka\business-flow-e2e.ps1
.\kafka\error-resilience-e2e.ps1
.\kafka\admin-e2e.ps1
```

`business-flow-e2e.ps1` necesita el backend y los servicios locales disponibles, usa autenticación firmada solo para laboratorio y persiste solicitudes locales; no apuntarlo a PostgreSQL cloud/compartido. `error-resilience-e2e.ps1` usa mensajes sintéticos, topics temporales `ev3-lab-*` y H2 en memoria. No emplear mensajes directos de Kafka CLI como sustituto del flujo real.

## RabbitMQ EV2

La configuración local de [`rabbitmq/docker-compose.yml`](rabbitmq/docker-compose.yml) conserva tres nodos RabbitMQ 4, con volúmenes separados, puertos AMQP 5672/5673/5674 y consola 15672/15673/15674. Los exchanges son durables y las colas operativas y DLQ son quorum queues.

| Exchange | Routing key | Cola |
|---|---|---|
| `pedidos360.solicitudes.events` | `solicitud.creada` | `pedidos360.notificaciones.queue` |
| `pedidos360.solicitudes.events` | `solicitud.aprobada` | Notificaciones y `pedidos360.documentos.queue` |
| `pedidos360.solicitudes.events` | `solicitud.rechazada` | `pedidos360.notificaciones.queue` |
| `pedidos360.dlx` | `notificaciones.dead` / `documentos.dead` | DLQ correspondiente |

Los consumers usan ACK manual, prefetch 1 y reintentos limitados; los errores agotados se rechazan con `requeue=false` y se enrutan por DLX. La topología la declaran `RabbitTopologyConfig`, `RabbitNotificationConfig` y `RabbitDocumentConfig`; las pruebas incluyen `NotificationConsumerTest`, `DocumentConsumerTest`, `RabbitAdminControllerTest` y `RabbitAdminServiceTest`. Rabbit Admin valida los DTO y solo actualiza una cola si está vacía y sin consumidores, eliminándola y recreándola. El productor llama `RabbitTemplate.convertAndSend`; el código no configura explícitamente el modo de entrega por mensaje, por lo que no se afirma persistencia del mensaje por esa propiedad.

Una prueba local controlada confirmó failover de líder de quorum queue: `rabbit@rabbitmq-2` fue reemplazado por `rabbit@rabbitmq-3`, y el mensaje de prueba siguió disponible; luego se restauró el tercer nodo y se eliminó la cola temporal. No acredita alta disponibilidad ante pérdida del host.

**Evidencia histórica EV2:** el 2026-10-18 se validó una solicitud cloud hasta `APROBADA`, con ACK de Notificaciones y Documentos. Esa evidencia pertenece a la cuenta anterior y no sustituye la validación funcional pendiente de la cuenta nueva. La instancia RabbitMQ nueva también aloja tres nodos en un solo host EC2; no ofrece alta disponibilidad ante pérdida del host.

## Estado AWS y endpoints

Validación de solo lectura y despliegue: 2026-12-02, cuenta `370935937254`, región `us-east-1`. Se aplicó el plan aislado revisado: **56 recursos creados, 0 modificados y 0 destruidos**. La cuenta y la región se confirmaron mediante STS.

| Recurso | Estado verificado |
|---|---|
| Cognito | User Pool y cliente SPA público activos; Hosted UI abre con OAuth Authorization Code + PKCE; grupos `solicitantes` y `aprobadores`; Lambda de pre-token activa |
| API Gateway | HTTP API operativo; rutas protegidas con JWT y scopes; `GET /solicitudes/mias` sin token devuelve **401** |
| VPC Link / ALB | ALB interno; target del backend **healthy** en `/actuator/health` |
| ECS | Cuatro servicios `ACTIVE`, una tarea `RUNNING` cada uno: backend, Notificaciones, Documentos y Rabbit Admin |
| RDS PostgreSQL | `available`, cifrado, **no público**, single-AZ |
| RabbitMQ | EC2 interna con tres nodos RabbitMQ 4.4.1 en clúster, sin particiones; AMQP permitido solo desde security groups ECS |
| Amplify | Rama `main`, despliegue manual completado; build Angular servido por HTTPS |
| Kafka EV3 | Solo local; no se desplegó Kafka, Kafka UI, Kafka Admin ni Analytics/Metrics en AWS |

URLs verificadas:

- Frontend: <https://main.dtxusjagr41he.amplifyapp.com/>
- API Gateway: <https://rg1s7zzjuc.execute-api.us-east-1.amazonaws.com>
- Cognito Hosted UI: <https://dsy1107-romo3219801-us-east-1-jmqfzup0u.auth.us-east-1.amazoncognito.com>
- `GET /solicitudes/mias` sin JWT: **401**; preflight CORS desde Amplify: **204** con el origen correcto.
- `/` y `/config.json` de Amplify responden **200**. La configuración pública del cliente Cognito y API está en `frontend/public/config.json`; no contiene client secret.

La instancia RabbitMQ falló inicialmente porque el script cloud-init comenzaba con espacios antes del shebang. También se detectó que montar su configuración desde `/tmp` impedía recuperar los contenedores tras un stop/start. Se corrigió el shebang, se trasladó la configuración a `/etc/pedidos360/rabbitmq/rabbitmq.conf` y se aplicaron únicamente dos actualizaciones in-place revisadas (0 altas y 0 destrucciones). El bootstrap SSM volvió a levantar el clúster usando los volúmenes existentes; `terraform fmt`, `validate` y el plan sin diferencias pasaron. No se abrió AMQP a Internet ni se eliminaron volúmenes.

**Pendiente de validación real:** no se crearon usuarios ni se recibieron credenciales. Por ello no se ha probado HTTP 403 con usuario sin permisos, login con cuentas asignadas, creación/aprobación/rechazo cloud, mensajes/ACK de negocio RabbitMQ ni persistencia y consulta de filas RDS. El Hosted UI visible demuestra disponibilidad del login, no autenticación exitosa. El backend usa imágenes EV2 publicadas desde el commit `8370645abd3afd36ea0444c36275dc354b758e12`; no afirmar que AWS ejecuta el último código EV3 local. Kafka cloud está deshabilitado (`KAFKA_ENABLED=false`).

### Imágenes ECR y estado Terraform

Los cuatro repositorios ECR y task definitions coinciden por digest. Los tags del commit `8370645abd3afd36ea0444c36275dc354b758e12` y `latest` apuntan a:

| ECR | Digest SHA-256 |
|---|---|
| `dsy1107-romo3219801-backend` | `61cd3e3331ffbf1b9ff5226555df826b981f60a50577862c987a5dae531a27f0` |
| `dsy1107-romo3219801-notificaciones` | `bd1f7413fac15dd51a20967f601b4863724942403ae3eeca87ee1f697e5fe886` |
| `dsy1107-romo3219801-documentos` | `b919938c036e14d13766068554d5d5fe71a6b4bacab59fd1615e08c1667fe78e` |
| `dsy1107-romo3219801-rabbit-admin` | `873e078122c733e0bb77c76f2012c258a31c455404037da308990724a6161424` |

El state vigente y su respaldo están fuera de Git, en almacenamiento privado; el state EV2 antiguo no se copió. Un clon limpio no contiene el state aplicado: restaurar el respaldo autorizado en `terraform/recovery-block008` antes de planificar. Si no se dispone de ese respaldo, detenerse y preparar importación revisada de los recursos existentes; un state vacío podría proponer duplicarlos. Mantener fuera de Git state, planes, tfvars privados, credenciales y ZIP de Lambda.

```powershell
$account = aws sts get-caller-identity --query Account --output text
if ($LASTEXITCODE -ne 0 -or $account -ne "370935937254") { throw "Cuenta AWS incorrecta" }
Set-Location terraform\recovery-block008
terraform init -lockfile=readonly
terraform fmt -check -recursive
terraform validate
terraform plan -lock=true
```

Revisar siempre la cuenta y cada acción antes de cualquier apply. No ejecutar `destroy` como parte de esta validación.

### Reproducir el despliegue de Angular

`frontend/public/config.json` contiene valores públicos de este entorno. Para otro entorno, ajustar únicamente URL, client ID y redirect URI autorizados; no añadir secretos. La rama Amplify `main` tiene builds automáticos desactivados. Desde PowerShell:

```powershell
Set-Location frontend
npm ci
npm run build
$appId = "dtxusjagr41he"
$branch = "main"
$zip = Join-Path $env:TEMP "pedidos360-frontend.zip"
Compress-Archive -Path "dist\frontend\browser\*" -DestinationPath $zip -Force
$deployment = aws amplify create-deployment --app-id $appId --branch-name $branch --region us-east-1 --output json | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw "No se pudo crear el despliegue Amplify" }
$uploadCode = curl.exe --silent --show-error --request PUT --upload-file $zip $deployment.zipUploadUrl --output NUL --write-out "%{http_code}"
if ($LASTEXITCODE -ne 0 -or $uploadCode -ne "200") { throw "Falló la carga del paquete Amplify" }
aws amplify start-deployment --app-id $appId --branch-name $branch --job-id $deployment.jobId --region us-east-1
if ($LASTEXITCODE -ne 0) { throw "No se pudo iniciar el despliegue Amplify" }
Remove-Item -LiteralPath $zip -Force
```

No imprimir ni registrar `zipUploadUrl`; es una URL temporal firmada. Confirmar el estado final del job con `aws amplify get-job`.

### Costos, control y evidencias finales

No hay alarmas AWS Budgets configuradas ni un destinatario autorizado para ellas. Cost Explorer reportó USD 0 para el 1 y 2 de diciembre, dato posiblemente retrasado y **no** equivalente al costo final. La estimación previa del stack completo es USD 4–5/24 h, USD 28–36/7 días y USD 120–155/30 días; no es una cotización. El uso de 30 días superaría el crédito de USD 50 informado. Revisar el costo real en Billing/Cost Explorer diariamente.

Después de la demostración, reducir tareas ECS a cero y detener la EC2 de RabbitMQ; RDS puede detenerse temporalmente (AWS la reinicia tras el límite del servicio). ALB, VPC Link, almacenamiento, ECR y otros componentes aún pueden generar cargos. No asumir que End Lab detiene todos los recursos. Estas medidas se documentan como opciones y no se ejecutaron; no se ejecutó `destroy`.

### Procedimiento pendiente de validación funcional

1. Abrir la [SPA de Amplify](https://main.dtxusjagr41he.amplifyapp.com/) y elegir **Iniciar sesión con Cognito**. Autenticarse en el Hosted UI con una cuenta de prueba existente del grupo `solicitantes`; no usar credenciales reales de clientes.
2. Crear dos solicitudes con datos sintéticos, guardar sus IDs y confirmar en la SPA que ambas quedan `PENDIENTE`.
3. Cerrar sesión y volver a entrar con la cuenta del grupo `aprobadores`. Confirmar que ve las dos solicitudes pendientes; aprobar la primera y rechazar la segunda con un motivo sintético.
4. Volver a consultar ambas por sus IDs y guardar evidencia de `APROBADA` y `RECHAZADA`. Consultar las mismas filas desde una herramienta autorizada dentro de la VPC; RDS es privado y no se debe abrir al equipo local ni a Internet.
5. Correlacionar IDs y estados con logs del backend y consumidores RabbitMQ/ACK. No presentar el estado `RUNNING` de un contenedor como prueba de que procesó estos mensajes.
6. La ruta protegida sin token ya devuelve 401. Para probar 403 falta una cuenta autorizada sin grupo/scope; no se ha creado una y no se debe alterar el grupo de las cuentas existentes.

Capturas para entregar, ocultando correo, identificadores personales, tokens y credenciales:

1. Cognito Hosted UI y retorno a Amplify tras login real.
2. Solicitud creada con estado `PENDIENTE`, y vistas con decisión `APROBADA` y `RECHAZADA`.
3. API sin token (401) y, usando cuenta sin permisos, respuesta 403.
4. Evidencia de filas correspondientes en PostgreSQL RDS y ACK/colas en RabbitMQ Management.
5. Servicios ECS y target group healthy; configuración Amplify publicada.
6. Para Kafka local: Kafka UI/topics/ISR/grupos/lag, Metrics persistidas tras reinicio y operaciones temporales/rechazos Kafka Admin; ver [README-EV3.md](README-EV3.md).

## Estructura principal

| Ruta | Contenido |
|---|---|
| `backend/` | API Spring Boot, entidades/repositorios PostgreSQL, seguridad y productores RabbitMQ/Kafka |
| `frontend/` | Aplicación Angular y configuración runtime |
| `microservices/` | Notificaciones, documentos, Rabbit Admin, Analytics, Metrics y Kafka Admin |
| `rabbitmq/` | Docker Compose, configuración de nodos y ejemplo de entorno local |
| `kafka/` | Docker Compose, inicialización de topics y pruebas E2E |
| `terraform/recovery-block008/` | Copia aislada Terraform para recuperación AWS; state local no versionado |
| `.github/workflows/` | Workflows de compilación y despliegues manuales |
| `README-EV3.md` | Diseño, comandos, evidencias y rúbrica de los componentes Kafka EV3 |

## Entrega y documentación

La consolidación de documentación deja dos guías: este README del sistema completo y [README-EV3.md](README-EV3.md) para Kafka EV3. Los reportes históricos se respaldaron fuera del repositorio antes de retirar documentos redundantes. No se incluyen credenciales, tokens, `.env` ni Terraform state.
