using System.Text.Json;
using StackExchange.Redis;

namespace BuildingBlocks.Redis.Caching;

public sealed class RedisCacheService : ICacheService
{
    private readonly IDatabase _database;
    private readonly string _keyPrefix;

    public RedisCacheService(IConnectionMultiplexer redis)
        : this(redis, "dos:cache:")
    {
    }

    public RedisCacheService(IConnectionMultiplexer redis, string keyPrefix)
    {
        _database = redis.GetDatabase();
        _keyPrefix = keyPrefix;
    }

    public async Task<T?> GetAsync<T>(string key, CancellationToken cancellationToken = default)
    {
        var value = await _database.StringGetAsync((RedisKey)(_keyPrefix + key));
        if (!value.HasValue)
        {
            return default;
        }

        return JsonSerializer.Deserialize<T>((string)value!);
    }

    public Task SetAsync<T>(string key, T value, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        var json = JsonSerializer.Serialize(value);
        return _database.StringSetAsync((RedisKey)(_keyPrefix + key), json, ttl);
    }

    public Task RemoveAsync(string key, CancellationToken cancellationToken = default)
    {
        return _database.KeyDeleteAsync((RedisKey)(_keyPrefix + key));
    }

    public async Task<T> GetOrCreateAsync<T>(
        string key,
        TimeSpan ttl,
        Func<CancellationToken, Task<T>> factory,
        CancellationToken cancellationToken = default)
    {
        var cached = await GetAsync<T>(key, cancellationToken);
        if (cached is not null)
        {
            return cached;
        }

        var value = await factory(cancellationToken);
        await SetAsync(key, value, ttl, cancellationToken);
        return value;
    }
}
