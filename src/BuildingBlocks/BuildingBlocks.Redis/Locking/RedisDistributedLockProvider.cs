using System.Security.Cryptography;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

namespace BuildingBlocks.Redis.Locking;

/// <summary>
/// Khóa phân tán trên Redis theo thuật toán single-instance của Redis docs:
/// <list type="number">
///   <item>Acquire: <c>SET key token NX PX lease</c> – nguyên tử, chỉ một client thành công.</item>
///   <item>Renew (watchdog): Lua "nếu GET key == token thì PEXPIRE" – không gia hạn khóa của người khác.</item>
///   <item>Release: Lua "nếu GET key == token thì DEL" – không xóa nhầm khóa đã hết hạn và bị người khác chiếm.</item>
/// </list>
/// Với nhiều Redis master độc lập có thể nâng cấp lên RedLock (quorum N/2+1) bằng RedLock.net
/// mà không đổi interface <see cref="IDistributedLockProvider"/>.
/// </summary>
public sealed class RedisDistributedLockProvider : IDistributedLockProvider
{
    private const string RenewScript = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('PEXPIRE', KEYS[1], ARGV[2])
        end
        return 0
        """;

    private const string ReleaseScript = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('DEL', KEYS[1])
        end
        return 0
        """;

    private readonly IConnectionMultiplexer _redis;
    private readonly DistributedLockOptions _options;
    private readonly ILogger<RedisDistributedLockProvider> _logger;

    public RedisDistributedLockProvider(
        IConnectionMultiplexer redis,
        IOptions<DistributedLockOptions> options,
        ILogger<RedisDistributedLockProvider> logger)
    {
        _redis = redis;
        _options = options.Value;
        _logger = logger;
    }

    public async Task<IDistributedLockHandle?> TryAcquireAsync(
        string resource, TimeSpan leaseTime, TimeSpan waitTime, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(resource);
        if (leaseTime <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseTime), "Lease time must be positive.");
        }

        var key = (RedisKey)(_options.KeyPrefix + resource);
        var token = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
        var database = _redis.GetDatabase();
        var deadline = DateTimeOffset.UtcNow + waitTime;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (await database.StringSetAsync(key, token, leaseTime, When.NotExists))
            {
                _logger.LogDebug("Acquired lock {Resource} (token {Token}, lease {Lease})", resource, token, leaseTime);
                return new RedisLockHandle(this, database, key, resource, token, leaseTime);
            }

            if (DateTimeOffset.UtcNow >= deadline)
            {
                _logger.LogDebug("Could not acquire lock {Resource} within {WaitTime}", resource, waitTime);
                return null;
            }

            // Jitter để tránh các tiến trình tranh chấp đồng bộ nhịp (lock convoy).
            var delayMs = Random.Shared.Next(
                (int)_options.MinRetryDelay.TotalMilliseconds,
                (int)_options.MaxRetryDelay.TotalMilliseconds + 1);
            await Task.Delay(delayMs, cancellationToken);
        }
    }

    private sealed class RedisLockHandle : IDistributedLockHandle
    {
        private readonly RedisDistributedLockProvider _owner;
        private readonly IDatabase _database;
        private readonly RedisKey _key;
        private readonly TimeSpan _leaseTime;
        private readonly CancellationTokenSource _lockLostCts = new();
        private readonly CancellationTokenSource _renewalStopCts = new();
        private readonly Task _renewalLoop;
        private int _disposed;

        public RedisLockHandle(
            RedisDistributedLockProvider owner, IDatabase database, RedisKey key, string resource, string token, TimeSpan leaseTime)
        {
            _owner = owner;
            _database = database;
            _key = key;
            Resource = resource;
            Token = token;
            _leaseTime = leaseTime;
            _renewalLoop = Task.Run(RenewLoopAsync);
        }

        public string Resource { get; }

        public string Token { get; }

        public CancellationToken LockLost => _lockLostCts.Token;

        private async Task RenewLoopAsync()
        {
            var interval = TimeSpan.FromTicks(_leaseTime.Ticks / Math.Max(2, _owner._options.RenewalDivisor));
            var lastSuccessfulRenewal = DateTimeOffset.UtcNow;
            using var timer = new PeriodicTimer(interval);

            try
            {
                while (await timer.WaitForNextTickAsync(_renewalStopCts.Token))
                {
                    try
                    {
                        var result = (long)await _database.ScriptEvaluateAsync(
                            RenewScript, [_key], [Token, (long)_leaseTime.TotalMilliseconds]);

                        if (result == 0)
                        {
                            _owner._logger.LogWarning("Lock {Resource} was lost (expired or taken by another owner)", Resource);
                            await _lockLostCts.CancelAsync();
                            return;
                        }

                        lastSuccessfulRenewal = DateTimeOffset.UtcNow;
                    }
                    catch (Exception ex) when (ex is RedisException or TimeoutException)
                    {
                        // Không liên lạc được Redis: sau một lease kể từ lần gia hạn cuối, phải giả định đã mất khóa.
                        if (DateTimeOffset.UtcNow - lastSuccessfulRenewal >= _leaseTime)
                        {
                            _owner._logger.LogError(ex, "Lock {Resource} considered lost: Redis unreachable for a full lease", Resource);
                            await _lockLostCts.CancelAsync();
                            return;
                        }

                        _owner._logger.LogWarning(ex, "Failed to renew lock {Resource}; will retry", Resource);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // Dừng gia hạn do Dispose.
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            await _renewalStopCts.CancelAsync();
            try
            {
                await _renewalLoop;
            }
            catch (Exception ex)
            {
                _owner._logger.LogDebug(ex, "Renewal loop for {Resource} ended with error", Resource);
            }

            try
            {
                var released = (long)await _database.ScriptEvaluateAsync(ReleaseScript, [_key], [Token]);
                if (released == 0)
                {
                    _owner._logger.LogWarning("Lock {Resource} had already expired before release", Resource);
                }
                else
                {
                    _owner._logger.LogDebug("Released lock {Resource}", Resource);
                }
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                // Không giải phóng được: khóa sẽ tự hết hạn sau lease (an toàn nhờ TTL).
                _owner._logger.LogWarning(ex, "Failed to release lock {Resource}; it will expire after its lease", Resource);
            }
            finally
            {
                _lockLostCts.Dispose();
                _renewalStopCts.Dispose();
            }
        }
    }
}
