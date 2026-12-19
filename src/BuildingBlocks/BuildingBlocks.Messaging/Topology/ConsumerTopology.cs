using BuildingBlocks.Contracts.Messaging;

namespace BuildingBlocks.Messaging.Topology;

/// <summary>
/// Mô tả topology của một consumer: exchange nguồn, queue chính, các tầng retry (delay tăng dần) và DLQ.
/// <para>
/// Topology được định nghĩa tập trung ở <see cref="KnownTopologies"/> vì cả PRODUCER lẫn CONSUMER đều
/// khai báo (declare) nó lúc khởi động: RabbitMQ yêu cầu các lần declare phải có cùng arguments,
/// nếu lệch sẽ bị lỗi PRECONDITION_FAILED. Producer declare queue đích để bản tin không bị "rơi"
/// (unroutable) khi consumer chưa từng khởi động.
/// </para>
/// </summary>
public sealed record ConsumerTopology
{
    public required string Exchange { get; init; }
    public string ExchangeType { get; init; } = "topic";
    public required string Queue { get; init; }
    public required string RoutingKey { get; init; }

    /// <summary>
    /// Delay (ms) cho từng lần retry – mỗi phần tử là một retry queue riêng với TTL cố định
    /// (tránh head-of-line blocking của per-message TTL). Exponential backoff: 5s, 30s, 2m.
    /// </summary>
    public IReadOnlyList<int> RetryDelaysMs { get; init; } = [5_000, 30_000, 120_000];

    public string DeadLetterExchange { get; init; } = MessagingTopology.Exchanges.DeadLetter;

    /// <summary>
    /// Quorum queue: sao chép Raft, bền vững, hỗ trợ <c>x-delivery-limit</c> (chống poison message
    /// làm consumer crash-loop vô hạn).
    /// </summary>
    public string QueueType { get; init; } = "quorum";

    public int DeliveryLimit { get; init; } = 10;

    public string DeadLetterQueue => MessagingTopology.DeadLetterQueue(Queue);

    public string RetryQueue(int attempt) => MessagingTopology.RetryQueue(Queue, attempt);

    public int MaxRetryAttempts => RetryDelaysMs.Count;
}

public static class KnownTopologies
{
    public static readonly ConsumerTopology OrderWorkerCreateOrder = new()
    {
        Exchange = MessagingTopology.Exchanges.OrderCommands,
        Queue = MessagingTopology.Queues.OrderWorkerCreateOrder,
        RoutingKey = MessagingTopology.RoutingKeys.CreateOrder,
        RetryDelaysMs = [5_000, 30_000, 120_000]
    };

    public static readonly ConsumerTopology NotificationOrderStatusChanged = new()
    {
        Exchange = MessagingTopology.Exchanges.OrderEvents,
        Queue = MessagingTopology.Queues.NotificationOrderStatusChanged,
        RoutingKey = MessagingTopology.RoutingKeys.OrderStatusChanged,
        // Thông báo real-time mất giá trị nhanh => retry ngắn hơn.
        RetryDelaysMs = [1_000, 5_000, 15_000]
    };
}
