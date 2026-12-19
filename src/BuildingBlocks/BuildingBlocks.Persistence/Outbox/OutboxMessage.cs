namespace BuildingBlocks.Persistence.Outbox;

public sealed class OutboxMessage
{
    public Guid Id { get; set; }
    public required string MessageType { get; set; }
    public required string RoutingKey { get; set; }
    public required string Exchange { get; set; }
    public required string Payload { get; set; }
    public required string CorrelationId { get; set; }
    public required string? CausationId { get; set; }
    public DateTimeOffset OccurredAtUtc { get; set; }
    public DateTimeOffset? ProcessedAtUtc { get; set; }
    public DateTimeOffset? LockExpiresAtUtc { get; set; }
    public int AttemptCount { get; set; }
    public string? LastError { get; set; }

    public bool IsProcessed => ProcessedAtUtc.HasValue;
}
