namespace BuildingBlocks.Persistence.Outbox;

public sealed class OutboxPublisherOptions
{
    public const string SectionName = "Outbox";
    public int BatchSize { get; set; } = 20;
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);
    public TimeSpan LockDuration { get; set; } = TimeSpan.FromMinutes(1);
}
