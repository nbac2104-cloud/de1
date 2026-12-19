namespace BuildingBlocks.Contracts.Messaging;

/// <summary>
/// Quy ước đặt tên có cấu trúc phân cấp (Structured Naming) cho toàn bộ topology RabbitMQ:
/// <code>
///   Exchange    : {bounded-context}.{kind}                     vd: orders.commands, orders.events
///   Routing key : {bounded-context}.{kind}.{action}            vd: orders.commands.create
///   Queue       : {consumer-service}.{routing-key}             vd: order-worker.orders.commands.create
///   Retry queue : {queue}.retry.{attempt}                      vd: order-worker.orders.commands.create.retry.1
///   DLQ         : {queue}.dlq
/// </code>
/// Tên queue chứa tên consumer => nhiều service khác nhau có thể cùng subscribe một routing key
/// (pub/sub) mà mỗi service vẫn có hàng đợi riêng (competing consumers bên trong service).
/// </summary>
public static class MessagingTopology
{
    public static class Exchanges
    {
        public const string OrderCommands = "orders.commands";
        public const string OrderEvents = "orders.events";
        public const string DeadLetter = "orders.dlx";
    }

    public static class RoutingKeys
    {
        public const string CreateOrder = "orders.commands.create";
        public const string OrderStatusChanged = "orders.events.status-changed";

        /// <summary>Wildcard cho các consumer muốn nghe mọi sự kiện đơn hàng (audit, analytics...).</summary>
        public const string AllOrderEvents = "orders.events.#";
    }

    public static class Consumers
    {
        public const string OrderWorker = "order-worker";
        public const string NotificationService = "notification-service";
    }

    public static class Queues
    {
        public const string OrderWorkerCreateOrder = Consumers.OrderWorker + "." + RoutingKeys.CreateOrder;
        public const string NotificationOrderStatusChanged = Consumers.NotificationService + "." + RoutingKeys.OrderStatusChanged;
    }

    public static string RetryQueue(string queue, int attempt) => $"{queue}.retry.{attempt}";

    public static string DeadLetterQueue(string queue) => $"{queue}.dlq";
}

/// <summary>Tên các AMQP header tùy biến – tiền tố "x-" theo quy ước.</summary>
public static class MessageHeaders
{
    public const string CorrelationId = "x-correlation-id";
    public const string CausationId = "x-causation-id";
    public const string RetryCount = "x-retry-count";
    public const string LamportTimestamp = "x-lamport-ts";
    public const string ProducedBy = "x-produced-by";
    public const string OriginalQueue = "x-original-queue";
    public const string LastError = "x-last-error";
    public const string FailedAtUtc = "x-failed-at-utc";
}

/// <summary>Tên HTTP header dùng chung.</summary>
public static class HttpHeaderNames
{
    public const string CorrelationId = "X-Correlation-ID";
    public const string IdempotencyKey = "Idempotency-Key";
    public const string IdempotentReplayed = "Idempotent-Replayed";
}
