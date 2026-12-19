using Microsoft.EntityFrameworkCore;

namespace BuildingBlocks.Persistence.Outbox;

public sealed class OutboxDbContext : DbContext
{
    public OutboxDbContext(DbContextOptions<OutboxDbContext> options)
        : base(options)
    {
    }

    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var entity = modelBuilder.Entity<OutboxMessage>();
        entity.ToTable("outbox_messages");
        entity.HasKey(x => x.Id);
        entity.Property(x => x.Id).ValueGeneratedNever();
        entity.Property(x => x.MessageType).HasMaxLength(512).IsRequired();
        entity.Property(x => x.RoutingKey).HasMaxLength(512).IsRequired();
        entity.Property(x => x.Exchange).HasMaxLength(512).IsRequired();
        entity.Property(x => x.Payload).IsRequired();
        entity.Property(x => x.CorrelationId).HasMaxLength(128).IsRequired();
        entity.Property(x => x.CausationId).HasMaxLength(128);
        entity.Property(x => x.LastError).HasMaxLength(4000);
        entity.HasIndex(x => new { x.ProcessedAtUtc, x.OccurredAtUtc });
        entity.HasIndex(x => x.LockExpiresAtUtc);
    }
}
