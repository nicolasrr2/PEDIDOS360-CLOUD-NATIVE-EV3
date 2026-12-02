# Pedidos360 — DSY1107 EV3

Pedidos360 es una aplicación cloud-native para crear, consultar y resolver solicitudes. EV3 conserva la aplicación funcional de EV2 (Angular, Spring Boot, PostgreSQL, Cognito/JWT y RabbitMQ) e incorpora un flujo Kafka opcional, de ejecución local. El detalle de sus topics, consumers, administración y rúbrica está en [README-EV3.md](README-EV3.md).

## Estado de implementación

- **Local:** backend y microservicios Java, frontend Angular, PostgreSQL, clúster RabbitMQ y plataforma Kafka EV3.
- **AWS:** solo se crearon cuatro repositorios ECR y se publicaron las imágenes EV2. Cognito, RDS, API Gateway, ECS, ALB, RabbitMQ cloud y Amplify no están desplegados en la cuenta nueva. No afirmar que existe una aplicación cloud funcional.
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

La arquitectura cloud del diagrama es el diseño Terraform, no el estado desplegado actual. El flujo Kafka y sus garantías se describen en [README-EV3.md](README-EV3.md).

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

La SPA queda en `http://localhost:4200/`. Para incorporar Kafka, iniciar los servicios y consumers con el procedimiento de [README-EV3.md](README-EV3.md). No habilitar Kafka por defecto ni en el backend cloud.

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

**Evidencia histórica cloud:** el 2026-10-18, en el entorno EV2 anterior, se verificó una solicitud desde `PENDIENTE` hasta `APROBADA`: Notificaciones confirmó creación y aprobación con ACK, Documentos procesó la aprobación y confirmó ACK; al cierre las colas operativas y DLQ estaban vacías. Tres contenedores RabbitMQ 4.3.6 (Erlang 27.3.4.19) funcionaban en un único host EC2; esto no era alta disponibilidad ante pérdida del host. Cognito PKCE y roles/scopes se observaron en esa aplicación histórica. Esa topología no fue revalidada en la cuenta AWS nueva; allí RabbitMQ cloud no está desplegado.

## Estado AWS y recuperación

### Recursos verificados

STS confirmó la cuenta autorizada y `us-east-1`. El 2026-12-02 se aplicó únicamente el plan aislado de cuatro repositorios ECR: 4 creados, 0 modificados y 0 eliminados. Las imágenes se publicaron con el HEAD `8370645abd3afd36ea0444c36275dc354b758e12` y `latest`.

| ECR | Digest SHA-256 | Bytes |
|---|---|---:|
| `dsy1107-romo3219801-backend` | `61cd3e3331ffbf1b9ff5226555df826b981f60a50577862c987a5dae531a27f0` | 184,432,062 |
| `dsy1107-romo3219801-notificaciones` | `bd1f7413fac15dd51a20967f601b4863724942403ae3eeca87ee1f697e5fe886` | 113,140,768 |
| `dsy1107-romo3219801-documentos` | `b919938c036e14d13766068554d5d5fe71a6b4bacab59fd1615e08c1667fe78e` | 113,140,754 |
| `dsy1107-romo3219801-rabbit-admin` | `873e078122c733e0bb77c76f2012c258a31c455404037da308990724a6161424` | 117,683,325 |

Los tags SHA y `latest` comparten digest en cada repositorio. El estado Terraform actual es local, independiente y contiene solo esos cuatro ECR; no se copió state EV2. State y planes se excluyen de Git. Un clon limpio debe importar los repositorios existentes a su nuevo state local antes de planificar:

```powershell
$account = aws sts get-caller-identity --query Account --output text
if ($LASTEXITCODE -ne 0 -or $account -ne "370935937254") {
    throw "Cuenta AWS incorrecta"
}
Set-Location terraform\recovery-block008
terraform init -lockfile=readonly
terraform import aws_ecr_repository.backend dsy1107-romo3219801-backend
terraform import aws_ecr_repository.notificaciones dsy1107-romo3219801-notificaciones
terraform import aws_ecr_repository.documentos dsy1107-romo3219801-documentos
terraform import aws_ecr_repository.rabbit_admin dsy1107-romo3219801-rabbit-admin
terraform plan
```

El plan integral posterior al bootstrap registró 56 altas, 0 cambios y 0 destrucciones; los cuatro ECR estaban `no-op`. Ese plan es una instantánea local; regenerarlo y revisarlo antes de cualquier autorización. No se ejecutó el apply integral. Las task definitions declaradas apuntan a ECR, pero ECS no fue creado y el pull/arranque de tareas no se verificó.

En la raíz aislada pasaron `terraform init -lockfile=readonly`, `terraform fmt -check -recursive` y `terraform validate`. Si una actualización de imágenes se aprueba expresamente, el siguiente procedimiento rebuild/push sirve desde la raíz del repositorio. Reemplazar `approvedSha` solo después de seleccionar/revisar el commit; este bloque no se ejecutó durante la consolidación:

```powershell
$account = aws sts get-caller-identity --query Account --output text
if ($LASTEXITCODE -ne 0 -or $account -ne "370935937254") {
    throw "Cuenta AWS incorrecta"
}
Set-Location terraform\recovery-block008
$backendRepo = terraform output -raw ecr_backend_repository_url
$notificationsRepo = terraform output -raw ecr_notificaciones_repository_url
$documentsRepo = terraform output -raw ecr_documentos_repository_url
$rabbitAdminRepo = terraform output -raw ecr_rabbit_admin_repository_url
Set-Location ..\..

$approvedSha = "8370645abd3afd36ea0444c36275dc354b758e12"
$tag = (git rev-parse HEAD).Trim()
if ($LASTEXITCODE -ne 0 -or $tag -ne $approvedSha) {
    throw "Revisar y aprobar explícitamente el commit antes de publicar"
}
& mvn -B -f backend\pom.xml clean package -DskipTests
if ($LASTEXITCODE -ne 0) { throw "Falló el build del JAR backend" }

$registry = ($backendRepo -split '/')[0]
aws ecr get-login-password --region us-east-1 |
    docker login --username AWS --password-stdin $registry
if ($LASTEXITCODE -ne 0) { throw "Falló el login ECR" }
$images = @(
    @{ Repository = $backendRepo; Dockerfile = "backend\Dockerfile"; Context = "backend" },
    @{ Repository = $notificationsRepo; Dockerfile = "microservices\notificaciones-service\Dockerfile"; Context = "microservices\notificaciones-service" },
    @{ Repository = $documentsRepo; Dockerfile = "microservices\documentos-service\Dockerfile"; Context = "microservices\documentos-service" },
    @{ Repository = $rabbitAdminRepo; Dockerfile = "microservices\rabbit-admin-service\Dockerfile"; Context = "microservices\rabbit-admin-service" }
)
foreach ($image in $images) {
    docker build --platform linux/amd64 --tag "$($image.Repository):$tag" --tag "$($image.Repository):latest" --file $image.Dockerfile $image.Context
    if ($LASTEXITCODE -ne 0) { throw "Falló docker build: $($image.Context)" }
    docker push "$($image.Repository):$tag"
    if ($LASTEXITCODE -ne 0) { throw "Falló docker push: $($image.Context)" }
    docker push "$($image.Repository):latest"
    if ($LASTEXITCODE -ne 0) { throw "Falló docker push latest: $($image.Context)" }
}
```

### Pendientes, costos y límites

- User Pool Cognito, App Client, API Gateway/JWT, VPC Link, ALB, ECS, RDS, EC2 RabbitMQ y Amplify no estaban disponibles en la cuenta nueva en la revisión cloud. No hay URLs funcionales, login Cognito cloud ni prueba de RDS cloud.
- Kafka, Kafka UI, Kafka Admin y consumers EV3 permanecen locales; no incluirlos en el stack AWS sin requerimiento y autorización expresa.
- La simulación IAM permitió acciones ECR y operaciones de presupuesto, pero no acredita permisos de todos los servicios ni `iam:PassRole`. El laboratorio/administrador debe confirmarlos antes del plan integral.
- Los workflows GitHub Actions de despliegue son manuales. Para ejecutarlos tras autorizar el stack se requieren variables de región, ECR, ECS cluster/servicios, Amplify app/branch y `VITE_COGNITO_DOMAIN`, `VITE_COGNITO_CLIENT_ID`, `VITE_REDIRECT_URI`, `VITE_API_URL`; las credenciales temporales se guardan solo en GitHub Secrets.
- AWS Budgets no tiene alertas configuradas. Cost Explorer mostraba USD 0 para el 1 y 2 de diciembre, pero puede retrasarse respecto del almacenamiento ECR. Los cuatro artefactos suman ~528 MB; el cargo exacto no se verificó.
- Estimación previa del stack completo (no cotización): USD 4–5/24 h, USD 28–36/7 días y USD 120–155/30 días. El mes completo superaría el crédito informado de USD 50; limitar una demostración a una ventana corta y habilitar alertas de gasto.
- La configuración aislada reutiliza la VPC existente y dos AZ; declara RDS privado/cifrado, `db.t3.micro`, 20 GB, single-AZ, backup de un día, protección y snapshot final; ALB interno; cuatro tareas Fargate mínimas (0.25 vCPU/512 MiB); RabbitMQ `t3.medium`; y secretos con período de recuperación de siete días. El código Java no usa AWS SDK, así que las task definitions no asignan el rol compartido del laboratorio como task role de aplicación; el execution role ECS y el instance profile EC2 sí dependen de roles preexistentes y sus permisos efectivos están pendientes. Son decisiones de diseño, no recursos existentes. El `.gitignore` de recuperación excluye state, planes, tfvars, caché de providers y ZIP generado por Lambda.
- La publicación RabbitMQ ocurre dentro del flujo EV2 antes del commit; Kafka usa `AFTER_COMMIT`. Sin outbox no hay atomicidad: RabbitMQ puede conservar un evento tras rollback y Kafka puede perder el evento si el proceso cae tras el commit y antes de publicar.

No ejecutar `terraform apply`, `destroy` ni workflows de despliegue sin revisar cuenta, permisos, costos, respaldo de RDS y un plan actualizado. No subir state, planes, `.env`, claves ni tokens.

### Evidencias que debe conservar el estudiante

1. STS con cuenta autorizada/región, ECR con tags y digests, y evidencia de que los demás servicios siguen pendientes.
2. Al estar disponible el stack: login Cognito con solicitante y aprobador; UI con estados y consulta PostgreSQL/RDS de las filas, ocultando tokens, datos personales y credenciales.
3. RabbitMQ Management con nodos, colas, bindings, consumidores, ACK y DLQ.
4. Kafka UI con topics, particiones, RF/ISR, consumer groups y lag; Metrics tras reinicio.
5. Kafka Admin con alta/configuración/eliminación de recursos temporales y rechazos HTTP 409 de recursos protegidos.
6. Consolas de Java, Angular, pruebas y `npm audit`; no presentar los JWT locales como Cognito real ni mensajes sintéticos como eventos de negocio.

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
