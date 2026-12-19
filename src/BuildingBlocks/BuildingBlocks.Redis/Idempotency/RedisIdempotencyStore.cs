using StackExchange.Redis;

namespace BuildingBlocks.Redis.Idempotency;

public sealed class RedisIdempotencyStore : IIdempotencyStore
{
    private readonly IDatabase _database;
    private readonly string _keyPrefix;

    public RedisIdempotencyStore(IConnectionMultiplexer redis)
    {
        _database = redis.GetDatabase();
        _keyPrefix = "dos:idem:";
    }

    public Task<bool> TryAcquireAsync(string key, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        return _database.StringSetAsync((RedisKey)(_keyPrefix + key), "1", ttl, When.NotExists);
    }
}
