namespace BuildingBlocks.Contracts.Events;

/// <summary>
/// Gắn tên logic + phiên bản schema cho message. Tên này được ghi vào AMQP property <c>type</c>,
/// giúp consumer nhận diện message mà không phụ thuộc vào tên CLR type (Openness / Interoperability).
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class MessageNameAttribute(string name) : Attribute
{
    public string Name { get; } = name;
}

/// <summary>
/// Lớp cơ sở cho mọi Integration Event (sự kiện đã xảy ra, bất biến, thì quá khứ).
/// </summary>
public abstract record IntegrationEvent
{
    /// <summary>Định danh duy nhất của sự kiện – khóa để consumer khử trùng lặp (idempotency).</summary>
    public Guid EventId { get; init; } = Guid.NewGuid();

    /// <summary>Thời điểm sự kiện xảy ra – LUÔN là UTC (offset +00:00).</summary>
    public DateTimeOffset OccurredAtUtc { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>Correlation ID truy vết xuyên suốt từ HTTP request ban đầu.</summary>
    public string CorrelationId { get; init; } = string.Empty;
}

public static class MessageNames
{
    public static string For<T>() => For(typeof(T));

    public static string For(Type type)
    {
        var attribute = (MessageNameAttribute?)Attribute.GetCustomAttribute(type, typeof(MessageNameAttribute));
        return attribute?.Name ?? type.Name;
    }
}
