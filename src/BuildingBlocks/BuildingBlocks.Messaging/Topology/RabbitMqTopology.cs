using RabbitMQ.Client;

namespace BuildingBlocks.Messaging.Topology;

/// <summary>
/// Khai báo topology idempotent (declare nhiều lần với cùng tham số là an toàn).
/// <code>
///   [exchange] --routingKey--> [queue] --(nack/reject, delivery-limit)--> [dlx] --> [queue.dlq]
///                                 |  ^
///      (consumer lỗi tạm thời)    |  | TTL hết hạn -> dead-letter về default exchange, routing key = queue
///                                 v  |
///                          [queue.retry.N]  (x-message-ttl = delay N)
/// </code>
/// </summary>
public static class RabbitMqTopology
{
    public static async Task DeclareExchangeAsync(
        IChannel channel, string exchange, string type = ExchangeType.Topic, CancellationToken cancellationToken = default)
    {
        await channel.ExchangeDeclareAsync(
            exchange: exchange,
            type: type,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);
    }

    public static async Task DeclareConsumerTopologyAsync(
        IChannel channel, ConsumerTopology topology, CancellationToken cancellationToken = default)
    {
        await DeclareExchangeAsync(channel, topology.Exchange, topology.ExchangeType, cancellationToken);
        await DeclareExchangeAsync(channel, topology.DeadLetterExchange, ExchangeType.Topic, cancellationToken);

        // 1. Queue chính
        var mainArguments = new Dictionary<string, object?>
        {
            ["x-queue-type"] = topology.QueueType,
            ["x-dead-letter-exchange"] = topology.DeadLetterExchange,
            ["x-dead-letter-routing-key"] = topology.DeadLetterQueue
        };
        if (topology.QueueType == "quorum")
        {
            mainArguments["x-delivery-limit"] = topology.DeliveryLimit;
        }

        await channel.QueueDeclareAsync(
            queue: topology.Queue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: mainArguments,
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(
            queue: topology.Queue,
            exchange: topology.Exchange,
            routingKey: topology.RoutingKey,
            arguments: null,
            cancellationToken: cancellationToken);

        // 2. Dead Letter Queue (parking lot) – bản tin chờ con người/công cụ xử lý lại.
        await channel.QueueDeclareAsync(
            queue: topology.DeadLetterQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?> { ["x-queue-type"] = topology.QueueType },
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(
            queue: topology.DeadLetterQueue,
            exchange: topology.DeadLetterExchange,
            routingKey: topology.DeadLetterQueue,
            arguments: null,
            cancellationToken: cancellationToken);

        // 3. Retry queues: không có consumer; hết TTL => dead-letter quay về queue chính.
        for (var attempt = 1; attempt <= topology.MaxRetryAttempts; attempt++)
        {
            await channel.QueueDeclareAsync(
                queue: topology.RetryQueue(attempt),
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: new Dictionary<string, object?>
                {
                    ["x-queue-type"] = topology.QueueType,
                    ["x-message-ttl"] = topology.RetryDelaysMs[attempt - 1],
                    ["x-dead-letter-exchange"] = string.Empty,
                    ["x-dead-letter-routing-key"] = topology.Queue
                },
                cancellationToken: cancellationToken);
        }
    }
}
