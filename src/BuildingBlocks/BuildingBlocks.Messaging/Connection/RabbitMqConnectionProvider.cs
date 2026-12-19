using BuildingBlocks.Messaging.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace BuildingBlocks.Messaging.Connection;

public interface IRabbitMqConnectionProvider
{
    /// <summary>
    /// Trả về connection dùng chung của tiến trình (một TCP connection, nhiều channel ghép kênh).
    /// Sau khi tạo thành công, client tự động recovery (connection + channel + consumer) khi mạng chập chờn.
    /// </summary>
    Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken);
}

internal sealed class RabbitMqConnectionProvider : IRabbitMqConnectionProvider, IAsyncDisposable
{
    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqConnectionProvider> _logger;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private IConnection? _connection;
    private bool _disposed;

    public RabbitMqConnectionProvider(IOptions<RabbitMqOptions> options, ILogger<RabbitMqConnectionProvider> logger)
    {
        _options = options.Value;
        _logger = logger;
    }

    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        // Khi đã có connection, KHÔNG tạo mới kể cả khi đang đóng: AutorecoveringConnection sẽ tự phục hồi.
        if (_connection is not null)
        {
            return _connection;
        }

        await _gate.WaitAsync(cancellationToken);
        try
        {
            return _connection ??= await CreateConnectionWithRetryAsync(cancellationToken);
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<IConnection> CreateConnectionWithRetryAsync(CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = _options.HostName,
            Port = _options.Port,
            VirtualHost = _options.VirtualHost,
            UserName = _options.UserName,
            Password = _options.Password,
            ClientProvidedName = _options.ClientProvidedName ?? $"{AppDomain.CurrentDomain.FriendlyName}@{Environment.MachineName}",
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
            NetworkRecoveryInterval = _options.NetworkRecoveryInterval,
            RequestedHeartbeat = _options.RequestedHeartbeat
        };

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var connection = await factory.CreateConnectionAsync(cancellationToken);
                AttachDiagnostics(connection);
                _logger.LogInformation(
                    "Connected to RabbitMQ {Host}:{Port} vhost '{VirtualHost}' as '{ClientName}'",
                    _options.HostName, _options.Port, _options.VirtualHost, factory.ClientProvidedName);
                return connection;
            }
            catch (Exception ex) when (ex is BrokerUnreachableException or ConnectFailureException or IOException
                                       && attempt < _options.InitialConnectRetryCount)
            {
                // Exponential backoff + jitter để tránh "thundering herd" khi nhiều instance cùng khởi động.
                var backoff = TimeSpan.FromMilliseconds(
                    _options.InitialConnectRetryBaseDelay.TotalMilliseconds * Math.Pow(2, attempt - 1)
                    + Random.Shared.Next(0, 250));
                var delay = backoff > TimeSpan.FromSeconds(30) ? TimeSpan.FromSeconds(30) : backoff;

                _logger.LogWarning(ex,
                    "RabbitMQ unreachable (attempt {Attempt}/{MaxAttempts}). Retrying in {DelayMs} ms",
                    attempt, _options.InitialConnectRetryCount, (int)delay.TotalMilliseconds);

                await Task.Delay(delay, cancellationToken);
            }
        }
    }

    private void AttachDiagnostics(IConnection connection)
    {
        connection.ConnectionShutdownAsync += (_, args) =>
        {
            if (args.Initiator != ShutdownInitiator.Application)
            {
                _logger.LogWarning("RabbitMQ connection lost: {ReplyCode} {ReplyText}. Automatic recovery will kick in",
                    args.ReplyCode, args.ReplyText);
            }

            return Task.CompletedTask;
        };

        connection.RecoverySucceededAsync += (_, _) =>
        {
            _logger.LogInformation("RabbitMQ connection recovered");
            return Task.CompletedTask;
        };

        connection.ConnectionRecoveryErrorAsync += (_, args) =>
        {
            _logger.LogError(args.Exception, "RabbitMQ connection recovery attempt failed");
            return Task.CompletedTask;
        };

        connection.ConnectionBlockedAsync += (_, args) =>
        {
            // Broker chặn publisher khi thiếu RAM/disk (flow control) – một dạng backpressure.
            _logger.LogWarning("RabbitMQ connection blocked by broker: {Reason}", args.Reason);
            return Task.CompletedTask;
        };

        connection.ConnectionUnblockedAsync += (_, _) =>
        {
            _logger.LogInformation("RabbitMQ connection unblocked");
            return Task.CompletedTask;
        };
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_connection is not null)
        {
            try
            {
                await _connection.CloseAsync();
                await _connection.DisposeAsync();
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Error while closing RabbitMQ connection");
            }
        }

        _gate.Dispose();
    }
}
