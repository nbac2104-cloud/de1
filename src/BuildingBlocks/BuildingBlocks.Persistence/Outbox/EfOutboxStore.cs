using Microsoft.EntityFrameworkCore;

namespace BuildingBlocks.Persistence.Outbox;

public sealed class EfOutboxStore : IOutboxStore
{
    private readonly OutboxDbContext _dbContext;

    public EfOutboxStore(OutboxDbContext dbContext)
    {
        _dbContext = dbContext;
    }

    public async Task AddAsync(OutboxMessage message, CancellationToken cancellationToken = default)
    {
        await _dbContext.OutboxMessages.AddAsync(message, cancellationToken);
        await _dbContext.SaveChangesAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<OutboxMessage>> ClaimPendingAsync(
        int batchSize, TimeSpan lockDuration, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);

        var now = DateTimeOffset.UtcNow;
        var lockUntil = now.Add(lockDuration);
        await using var transaction = await _dbContext.Database.BeginTransactionAsync(cancellationToken);

        var messages = await _dbContext.OutboxMessages
            .Where(x => x.ProcessedAtUtc == null &&
                        (x.LockExpiresAtUtc == null || x.LockExpiresAtUtc <= now))
            .OrderBy(x => x.OccurredAtUtc)
            .Take(batchSize)
            .ToListAsync(cancellationToken);

        foreach (var message in messages)
        {
            message.LockExpiresAtUtc = lockUntil;
            message.AttemptCount++;
        }

        await _dbContext.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return messages;
    }

    public async Task MarkProcessedAsync(Guid messageId, CancellationToken cancellationToken = default)
    {
        var message = await _dbContext.OutboxMessages.FindAsync([messageId], cancellationToken);
        if (message is null)
        {
            return;
        }

        message.ProcessedAtUtc = DateTimeOffset.UtcNow;
        message.LockExpiresAtUtc = null;
        message.LastError = null;
        await _dbContext.SaveChangesAsync(cancellationToken);
    }

    public async Task MarkFailedAsync(Guid messageId, string error, CancellationToken cancellationToken = default)
    {
        var message = await _dbContext.OutboxMessages.FindAsync([messageId], cancellationToken);
        if (message is null)
        {
            return;
        }

        message.LockExpiresAtUtc = null;
        message.LastError = error;
        await _dbContext.SaveChangesAsync(cancellationToken);
    }
}
