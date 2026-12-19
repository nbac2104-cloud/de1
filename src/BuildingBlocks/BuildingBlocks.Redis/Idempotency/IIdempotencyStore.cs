namespace BuildingBlocks.Redis.Idempotency;

public interface IIdempotencyStore
{
    Task<bool> TryAcquireAsync(string key, TimeSpan ttl, CancellationToken cancellationToken = default);
}
