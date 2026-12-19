using System.Collections.Concurrent;
using System.Diagnostics;
using BuildingBlocks.Contracts.Events;
using BuildingBlocks.Contracts.Messaging;
using BuildingBlocks.Core.Clocks;
using BuildingBlocks.Core.Correlation;
using BuildingBlocks.Messaging.Abstractions;
using BuildingBlocks.Messaging.Configuration;
using BuildingBlocks.Messaging.Connection;
using BuildingBlocks.Messaging.Serialization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace BuildingBlocks.Messaging.Publishing;

/// <summary>
/// Publisher dùng Publisher Confirms + mandatory flag.
/// <para>
/// Một channel AMQP không nên bị nhiều luồng publish đồng thời (thứ tự frame & delivery-tag confirm),
/// nên ta dùng một pool channel có giới hạn: mỗi lần publish "mượn" độc quyền một channel.
/// Pool size = mức song song tối đa của publish trong một tiến trình.
/// </para>
/// </summary>
public sealed class RabbitMqPublisher : IMessagePublisher, IRawMessagePublisher, IAsyncDisposable
{
    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly RabbitMqOptions _options;
    private readonly LamportClock _lamportClock;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<RabbitMqPublisher> _logger;
    private readonly SemaphoreSlim _poolGate;
    private readonly ConcurrentBag<IChannel> _idleChannels = new();
    private readonly string _producerName;
    private volatile bool _disposed;

    public RabbitMqPublisher(
        IRabbitMqConnectionProvider connectionProvider,
        IOptions<RabbitMqOptions> options,
        LamportClock lamportClock,
        TimeProvider timeProvider,
        ILogger<RabbitMqPublisher> logger)
    {
        _connectionProvider = connectionProvider;
        _options = options.Value;
        _lamportClock = lamportClock;
        _timeProvider = timeProvider;
        _logger = logger;
        _poolGate = new SemaphoreSlim(_options.PublisherChannelPoolSize, _options.PublisherChannelPoolSize);
        _producerName = AppDomain.CurrentDomain.FriendlyName;
    }

    public async Task PublishAsync<TMessage>(
        TMessage message,
        string exchange,
        string routingKey,
        PublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        options ??= new PublishOptions();

        // Ưu tiên: tham số tường minh > CorrelationId trong event > AsyncLocal context > sinh mới.
        var eventCorrelation = (message as IntegrationEvent)?.CorrelationId;
        var correlationId = options.CorrelationId
                            ?? (string.IsNullOrEmpty(eventCorrelation) ? null : eventCorrelation)
                            ?? CorrelationContext.Current
                            ?? CorrelationContext.NewId();

        var messageId = options.MessageId
                        ?? (message as IntegrationEvent)?.EventId.ToString("N")
                        ?? Guid.NewGuid().ToString("N");

        var lamport = _lamportClock.Tick();

        var headers = new Dictionary<string, object?>
        {
            [MessageHeaders.CorrelationId] = correlationId,
            [MessageHeaders.LamportTimestamp] = lamport,
            [MessageHeaders.ProducedBy] = _producerName
        };
        if (options.CausationId is not null)
        {
            headers[MessageHeaders.CausationId] = options.CausationId;
        }

        if (options.Headers is not null)
        {
            foreach (var (key, value) in options.Headers)
            {
                headers[key] = value;
            }
        }

        var properties = new BasicProperties
        {
            MessageId = messageId,
            CorrelationId = correlationId,
            Type = MessageNames.For<TMessage>(),
            ContentType = MessageSerializer.ContentType,
            ContentEncoding = "utf-8",
            DeliveryMode = DeliveryModes.Persistent, // ghi xuống đĩa – sống sót khi broker restart
            Timestamp = new AmqpTimestamp(_timeProvider.GetUtcNow().ToUnixTimeSeconds()),
            AppId = _producerName,
            Headers = headers
        };

        var body = MessageSerializer.Serialize(message);
        await PublishRawAsync(exchange, routingKey, properties, body, options.Mandatory, cancellationToken);

        _logger.LogInformation(
            "Published {MessageType} {MessageId} to {Exchange}/{RoutingKey} (lamport={Lamport}, correlation={CorrelationId})",
            properties.Type, messageId, exchange, routingKey, lamport, correlationId);
    }

    /// <summary>Publish bản tin đã serialize sẵn (dùng nội bộ cho retry / dead-letter).</summary>
    public async Task PublishRawAsync(
        string exchange,
        string routingKey,
        BasicProperties properties,
        ReadOnlyMemory<byte> body,
        bool mandatory,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var stopwatch = Stopwatch.StartNew();
        var channel = await RentChannelAsync(cancellationToken);
        var healthy = true;
        try
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(_options.PublishConfirmTimeout);

            // Với publisherConfirmationTrackingEnabled=true, lời gọi này chỉ hoàn tất khi broker ACK;
            // ném PublishException nếu broker NACK hoặc trả lại (basic.return) bản tin unroutable.
            await channel.BasicPublishAsync(exchange, routingKey, mandatory, properties, body, timeoutCts.Token);
        }
        catch (PublishException ex)
        {
            healthy = channel.IsOpen;
            var reason = ex.IsReturn ? "unroutable (returned by broker)" : "negatively acknowledged by broker";
            throw new MessagePublishException(
                $"Message {properties.MessageId} to '{exchange}/{routingKey}' was {reason}", ex);
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            // Hết thời gian chờ confirm: trạng thái channel không còn tin cậy => bỏ channel.
            healthy = false;
            throw new MessagePublishException(
                $"Timed out after {_options.PublishConfirmTimeout} waiting for broker confirm of message {properties.MessageId}", ex);
        }
        catch (Exception ex) when (ex is AlreadyClosedException or OperationInterruptedException or IOException)
        {
            healthy = false;
            throw new MessagePublishException(
                $"Broker connection/channel failure while publishing message {properties.MessageId}", ex);
        }
        finally
        {
            await ReturnChannelAsync(channel, healthy);
            _logger.LogDebug("Publish of {MessageId} took {ElapsedMs} ms", properties.MessageId, stopwatch.ElapsedMilliseconds);
        }
    }

    private async Task<IChannel> RentChannelAsync(CancellationToken cancellationToken)
    {
        await _poolGate.WaitAsync(cancellationToken);
        try
        {
            while (_idleChannels.TryTake(out var idle))
            {
                if (idle.IsOpen)
                {
                    return idle;
                }

                await DisposeChannelQuietlyAsync(idle);
            }

            var connection = await _connectionProvider.GetConnectionAsync(cancellationToken);
            return await connection.CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: true,
                    publisherConfirmationTrackingEnabled: true),
                cancellationToken);
        }
        catch
        {
            _poolGate.Release();
            throw;
        }
    }

    private async Task ReturnChannelAsync(IChannel channel, bool healthy)
    {
        try
        {
            if (healthy && channel.IsOpen && !_disposed)
            {
                _idleChannels.Add(channel);
            }
            else
            {
                await DisposeChannelQuietlyAsync(channel);
            }
        }
        finally
        {
            _poolGate.Release();
        }
    }

    private async Task DisposeChannelQuietlyAsync(IChannel channel)
    {
        try
        {
            if (channel.IsOpen)
            {
                await channel.CloseAsync();
            }

            await channel.DisposeAsync();
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Ignoring error while disposing publisher channel");
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        while (_idleChannels.TryTake(out var channel))
        {
            await DisposeChannelQuietlyAsync(channel);
        }

        _poolGate.Dispose();
    }
}
