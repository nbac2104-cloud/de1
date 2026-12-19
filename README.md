# Hệ thống xử lý đơn hàng & thông báo trạng thái phân tán

*Distributed Order Processing & Real-time Notification System*

Đồ án môn Hệ thống phân tán: nhận đơn hàng qua REST, xử lý bất đồng bộ qua message broker, rồi đẩy thông báo trạng thái real-time tới client.

**Tech stack:** .NET 8 (ASP.NET Core, Worker Service, SignalR) · RabbitMQ · PostgreSQL · Redis · YARP · Docker Compose

---

## 1. Kiến trúc tổng thể

```mermaid
flowchart LR
    C[Client<br/>REST + SignalR] --> GW[API Gateway<br/>YARP]
    GW -->|REST| API[Order.API]
    GW -->|WebSocket| NS[Notification.Service<br/>SignalR Hub]
    API -->|orders.commands.create| MQ1{{RabbitMQ<br/>orders.commands}}
    MQ1 --> W[Order.Worker]
    W --> DB[(PostgreSQL)]
    API --> DB
    W -->|orders.events.status-changed| MQ2{{RabbitMQ<br/>orders.events}}
    MQ2 --> NS
    NS <--> R[(Redis<br/>Backplane / Cache / Lock)]
    W <--> R
    NS --> C
```

Vòng đời đơn hàng: `Pending → Processing → Completed | Failed`.

## 2. Trạng thái hiện tại

| Hạng mục | Trạng thái |
|---|---|
| `BuildingBlocks.Contracts` (events, DTO, quy ước đặt tên) | Đã viết, build OK |
| `BuildingBlocks.Core` (Correlation, Lamport clock, deterministic GUID) | Đã viết, build OK |
| `BuildingBlocks.Messaging` (publisher confirms, consumer manual ACK, retry, DLQ, prefetch/worker pool) | Đã viết, build OK |
| `BuildingBlocks.Redis` (distributed lock, cache, idempotency, Redis health) | Đã viết, build OK |
| `BuildingBlocks.Web` (correlation middleware, exception handler, liveness/readiness) | Đã viết, build OK |
| `BuildingBlocks.Persistence` (Transactional Outbox, EF store, outbox publisher) | Tuần 6 – đã khởi tạo |
| Resilience (Polly retry, timeout, jitter) và RabbitMQ health | Tuần 7 – đã khởi tạo |
| `Order.API`, `Order.Worker`, `Notification.Service`, `Gateway` (YARP) | **Chưa làm** |
| `docker-compose.yml`, file `.sln` | Đã khởi tạo |
| unit test | Chưa làm |
| Tuần 8–9 (JWT, OpenTelemetry, k6) | Chưa bắt đầu |

> README này sẽ được cập nhật khi các service được hoàn thiện.

## 3. Cấu trúc thư mục

```
.
├── Directory.Build.props          # cấu hình build chung (net8.0, nullable...)
├── Directory.Packages.props       # quản lý phiên bản NuGet tập trung
├── README.md
└── src/
    ├── BuildingBlocks/
    │   ├── BuildingBlocks.Contracts/   # Integration events, DTO, MessagingTopology, hub contract
    │   ├── BuildingBlocks.Core/        # CorrelationContext, LamportClock, DeterministicGuid
    │   ├── BuildingBlocks.Messaging/   # RabbitMQ: connection, publisher, consumer, topology
    │   ├── BuildingBlocks.Redis/       # Redis connection + distributed lock
    │   └── BuildingBlocks.Web/         # middleware & mặc định dùng chung cho web service
    ├── Order.API/                 # (kế hoạch) REST: POST/GET /orders
    ├── Order.Worker/              # (kế hoạch) consumer xử lý đơn
    ├── Notification.Service/      # (kế hoạch) SignalR hub, stateless
    └── Gateway/                   # (kế hoạch) YARP
```

## 4. Các quyết định thiết kế chính

| Chủ đề (tuần) | Cách áp dụng |
|---|---|
| Decoupling, Openness (1) | `Contracts` không phụ thuộc hạ tầng; message là JSON có tên + version (`orders.order-created.v1`). |
| Giao tiếp MOM (2) | Persistent message, **Publisher Confirms** + `mandatory`; consumer **manual ACK**; quorum queue. |
| Lỗi & retry (2) | Retry queue theo TTL (exponential backoff 5s/30s/2m) → **DLQ** kèm header chẩn đoán; lỗi payload hỏng đi thẳng DLQ. |
| Concurrency (3) | `Channel<T>` bounded + `PrefetchCount` (backpressure 2 tầng), worker pool, mỗi message một DI scope, graceful shutdown. |
| Naming (4) | `exchange: orders.commands`, `routing key: orders.commands.create`, `queue: order-worker.orders.commands.create`; header `X-Correlation-ID` đi xuyên HTTP → AMQP → SignalR. |
| Đồng bộ hóa (5) | Timestamp UTC; `Version` mỗi lần đổi trạng thái (chống hiển thị ngược trạng thái); Lamport timestamp trong header AMQP; Redis lock theo `OrderId` (SET NX PX + Lua renew/release, kèm watchdog). |

## 5. Quy ước đặt tên messaging

| Loại | Mẫu | Ví dụ |
|---|---|---|
| Exchange | `{context}.{kind}` | `orders.commands`, `orders.events`, `orders.dlx` |
| Routing key | `{context}.{kind}.{action}` | `orders.commands.create`, `orders.events.status-changed` |
| Queue | `{consumer}.{routing-key}` | `order-worker.orders.commands.create` |
| Retry queue | `{queue}.retry.{n}` | `...create.retry.1` |
| DLQ | `{queue}.dlq` | `...create.dlq` |

## 6. Yêu cầu môi trường

- .NET SDK 8 trở lên (máy hiện có SDK 10 và runtime 8/9/10; dự án target `net8.0`)
- Docker Desktop (cho PostgreSQL, RabbitMQ, Redis; `docker-compose.yml` sẽ bổ sung ở bước tiếp theo)

## 7. Build

```powershell
dotnet build src/BuildingBlocks/BuildingBlocks.Messaging/BuildingBlocks.Messaging.csproj
```

Khi đã có solution và compose:

```powershell
docker compose up -d        # PostgreSQL, RabbitMQ (UI :15672), Redis
dotnet run --project src/Order.API
dotnet run --project src/Order.Worker
dotnet run --project src/Notification.Service
```

## 8. Lộ trình 9 tuần

| Tuần | Nội dung |
|---|---|
| 1 | Kiến trúc, contracts, docker-compose, khung API |
| 2 | RabbitMQ: publisher confirms, manual ACK, DLX + retry |
| 3 | Worker pool, prefetch, SignalR stateless + Redis backplane, auto-reconnect |
| 4 | YARP gateway, quy ước đặt tên, Correlation ID |
| 5 | UTC + version/sequence, Lamport clock, Redis distributed lock |
| 6 | Transactional Outbox, Idempotent Consumer, Cache-Aside |
| 7 | Polly, Health Checks, Chaos testing |
| 8 | JWT, bảo mật SignalR, RabbitMQ least privilege |
| 9 | OpenTelemetry + Jaeger, Web UI, k6 load test |
