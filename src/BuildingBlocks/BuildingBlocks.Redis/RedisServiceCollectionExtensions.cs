using BuildingBlocks.Redis.Locking;
using BuildingBlocks.Redis.Caching;
using BuildingBlocks.Redis.Idempotency;
using BuildingBlocks.Redis.Health;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace BuildingBlocks.Redis;

public static class RedisServiceCollectionExtensions
{
    public const string ConnectionStringName = "Redis";

    /// <summary>
    /// Đăng ký một <see cref="IConnectionMultiplexer"/> dùng chung cho cả tiến trình (thread-safe, ghép kênh).
    /// <c>AbortOnConnectFail=false</c>: service vẫn khởi động khi Redis tạm thời chưa sẵn sàng và tự kết nối lại.
    /// </summary>
    public static IServiceCollection AddRedis(this IServiceCollection services, IConfiguration configuration)
    {
        var connectionString = configuration.GetConnectionString(ConnectionStringName)
                               ?? throw new InvalidOperationException($"Connection string '{ConnectionStringName}' is missing.");

        services.TryAddSingleton<IConnectionMultiplexer>(sp =>
        {
            var logger = sp.GetRequiredService<ILoggerFactory>().CreateLogger("Redis");
            var options = ConfigurationOptions.Parse(connectionString);
            options.AbortOnConnectFail = false;
            options.ConnectRetry = 5;
            options.ReconnectRetryPolicy = new ExponentialRetry(deltaBackOffMilliseconds: 1000, maxDeltaBackOffMilliseconds: 30000);
            options.ClientName ??= $"{AppDomain.CurrentDomain.FriendlyName}@{Environment.MachineName}";

            var multiplexer = ConnectionMultiplexer.Connect(options);
            multiplexer.ConnectionFailed += (_, e) =>
                logger.LogWarning(e.Exception, "Redis connection failed ({FailureType}) to {EndPoint}", e.FailureType, e.EndPoint);
            multiplexer.ConnectionRestored += (_, e) =>
                logger.LogInformation("Redis connection restored to {EndPoint}", e.EndPoint);
            return multiplexer;
        });

        return services;
    }

    public static IServiceCollection AddRedisDistributedLock(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<DistributedLockOptions>().Bind(configuration.GetSection(DistributedLockOptions.SectionName));
        services.TryAddSingleton<IDistributedLockProvider, RedisDistributedLockProvider>();
        return services;
    }

    public static IServiceCollection AddRedisCache(this IServiceCollection services)
    {
        services.TryAddSingleton<ICacheService, RedisCacheService>();
        return services;
    }

    public static IServiceCollection AddRedisIdempotency(this IServiceCollection services)
    {
        services.TryAddSingleton<IIdempotencyStore, RedisIdempotencyStore>();
        return services;
    }

    public static IHealthChecksBuilder AddRedisHealthCheck(
        this IHealthChecksBuilder checks,
        string name = "redis")
        => checks.AddCheck<RedisHealthCheck>(name, tags: ["ready"]);
}
