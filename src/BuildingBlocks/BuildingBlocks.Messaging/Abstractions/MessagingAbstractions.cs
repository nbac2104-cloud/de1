namespace BuildingBlocks.Messaging.Abstractions;

/// <summary>Metadata của bản tin đang được xử lý (lấy từ AMQP properties/headers).</summary>
public sealed record MessageContext(
    string MessageId,
    string CorrelationId,
    string? CausationId,
    string? MessageType,
    int RetryCount,
    long LamportTimestamp,
    bool Redelivered,
    DateTimeOffset? SentAtUtc,
    string Queue);

/// <summary>Tùy chọn khi publish.</summary>
public sealed record PublishOptions
{
    /// <summary>MessageId – nên xác định (deterministic) để consumer khử trùng lặp khi producer gửi lại.</summary>
    public string? MessageId { get; init; }

    public string? CorrelationId { get; init; }

    /// <summary>MessageId của bản tin "gây ra" bản tin này – dựng được chuỗi nhân quả.</summary>
    public string? CausationId { get; init; }

    /// <summary>
    /// mandatory=true: nếu không có queue nào nhận (unroutable) broker trả bản tin lại và
    /// publish được coi là thất bại thay vì âm thầm bị hủy.
    /// </summary>
    public bool Mandatory { get; init; } = true;

    public IReadOnlyDictionary<string, object?>? Headers { get; init; }
}

public interface IMessagePublisher
{
    /// <summary>
    /// Publish bản tin persistent và CHỜ broker xác nhận (Publisher Confirms).
    /// Hoàn tất không lỗi = broker đã nhận và ghi bền vững (với quorum queue: đã replicate theo Raft).
    /// </summary>
    /// <exception cref="MessagePublishException">Broker NACK, bản tin unroutable, hoặc quá thời gian chờ confirm.</exception>
    Task PublishAsync<TMessage>(
        TMessage message,
        string exchange,
        string routingKey,
        PublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;
}

public interface IRawMessagePublisher
{
    Task PublishRawAsync(
        string exchange,
        string routingKey,
        RabbitMQ.Client.BasicProperties properties,
        ReadOnlyMemory<byte> body,
        bool mandatory,
        CancellationToken cancellationToken);
}

/// <summary>Handler nghiệp vụ cho một loại bản tin. Được resolve trong DI scope riêng cho từng bản tin.</summary>
public interface IMessageHandler<in TMessage>
    where TMessage : class
{
    Task HandleAsync(TMessage message, MessageContext context, CancellationToken cancellationToken);
}

/// <summary>Hook tùy chọn: được gọi khi bản tin bị chuyển vào DLQ (hết retry hoặc lỗi không thể retry).</summary>
public interface IDeadLetterHandler<in TMessage>
    where TMessage : class
{
    Task OnDeadLetteredAsync(TMessage message, MessageContext context, Exception exception, CancellationToken cancellationToken);
}

public sealed class MessagePublishException : Exception
{
    public MessagePublishException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}

/// <summary>Ném ra khi retry là vô nghĩa (payload hỏng, vi phạm hợp đồng...) => đi thẳng vào DLQ.</summary>
public sealed class NonRetryableMessageException : Exception
{
    public NonRetryableMessageException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}
