using System.Diagnostics;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading.Channels;
using BuildingBlocks.Contracts.Messaging;
using BuildingBlocks.Core.Clocks;
using BuildingBlocks.Core.Correlation;
using BuildingBlocks.Messaging.Abstractions;
using BuildingBlocks.Messaging.Configuration;
using BuildingBlocks.Messaging.Connection;
using BuildingBlocks.Messaging.Publishing;
using BuildingBlocks.Messaging.Serialization;
using BuildingBlocks.Messaging.Topology;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace BuildingBlocks.Messaging.Consuming;

/// <summary>
/// Consumer RabbitMQ tổng quát, áp dụng các nguyên lý:
/// <list type="bullet">
///   <item><b>Manual ACK</b>: chỉ ACK sau khi handler xử lý xong. Worker crash giữa chừng =&gt; broker tự redeliver.</item>
///   <item><b>Backpressure 2 tầng</b>: QoS prefetch (broker không đẩy quá N bản tin chưa ACK) +
///         <see cref="Channel{T}"/> bounded (dispatcher bị chặn khi worker pool bận).</item>
///   <item><b>Worker Pool</b>: <c>MaxConcurrency</c> task đọc song song từ channel; mỗi bản tin một DI scope riêng
///         (DbContext không bị chia sẻ giữa các luồng =&gt; thread-safety).</item>
///   <item><b>Retry tầng + DLQ</b>: lỗi tạm thời =&gt; republish sang retry queue có TTL (exponential backoff);
///         hết lượt hoặc lỗi không thể retry =&gt; DLQ kèm header chẩn đoán.</item>
///   <item><b>Graceful shutdown</b>: ngừng nhận (basic.cancel), trả các bản tin chưa bắt đầu về queue,
///         chờ bản tin đang xử lý hoàn tất trong <c>ShutdownTimeout</c>.</item>
///   <item><b>Self-healing</b>: channel bị đóng bất thường =&gt; dựng lại phiên consume.</item>
/// </list>
/// </summary>
public sealed class RabbitMqConsumer<TMessage> : BackgroundService
    where TMessage : class
{
    private const int MaxErrorHeaderLength = 1024;

    private readonly ConsumerTopology _topology;
    private readonly ConsumerOptions _options;
    private readonly IRabbitMqConnectionProvider _connectionProvider;
    private readonly RabbitMqPublisher _publisher;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly LamportClock _lamportClock;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<RabbitMqConsumer<TMessage>> _logger;

    public RabbitMqConsumer(
        ConsumerTopology topology,
        IOptionsMonitor<ConsumerOptions> optionsMonitor,
        IRabbitMqConnectionProvider connectionProvider,
        RabbitMqPublisher publisher,
        IServiceScopeFactory scopeFactory,
        LamportClock lamportClock,
        TimeProvider timeProvider,
        ILogger<RabbitMqConsumer<TMessage>> logger)
    {
        _topology = topology;
        _options = optionsMonitor.Get(topology.Queue);
        _connectionProvider = connectionProvider;
        _publisher = publisher;
        _scopeFactory = scopeFactory;
        _lamportClock = lamportClock;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    private enum SessionOutcome
    {
        Stopped,
        ChannelLost
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Nhường luồng khởi động cho host (StartAsync không bị chặn bởi vòng lặp consume).
        await Task.Yield();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var outcome = await RunSessionAsync(stoppingToken);
                if (outcome == SessionOutcome.Stopped)
                {
                    break;
                }

                _logger.LogWarning("Consumer channel for {Queue} was lost. Restarting session in {Delay}",
                    _topology.Queue, _options.ChannelRestartDelay);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Consumer session for {Queue} failed. Restarting in {Delay}",
                    _topology.Queue, _options.ChannelRestartDelay);
            }

            try
            {
                await Task.Delay(_options.ChannelRestartDelay, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        _logger.LogInformation("Consumer for {Queue} stopped", _topology.Queue);
    }

    private async Task<SessionOutcome> RunSessionAsync(CancellationToken stoppingToken)
    {
        var connection = await _connectionProvider.GetConnectionAsync(stoppingToken);
        await using var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: false, publisherConfirmationTrackingEnabled: false),
            stoppingToken);

        var channelLost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        channel.ChannelShutdownAsync += (_, args) =>
        {
            if (args.Initiator != ShutdownInitiator.Application)
            {
                _logger.LogWarning("Consumer channel for {Queue} shut down: {ReplyCode} {ReplyText}",
                    _topology.Queue, args.ReplyCode, args.ReplyText);
                channelLost.TrySetResult();
            }

            return Task.CompletedTask;
        };

        await RabbitMqTopology.DeclareConsumerTopologyAsync(channel, _topology, stoppingToken);
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: (ushort)_options.PrefetchCount, global: false, stoppingToken);

        using var sessionCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        using var processingCts = new CancellationTokenSource();

        var session = new ConsumerSession(
            channel,
            Channel.CreateBounded<InboundMessage>(new BoundedChannelOptions(_options.PrefetchCount)
            {
                SingleWriter = true,
                SingleReader = _options.MaxConcurrency == 1,
                FullMode = BoundedChannelFullMode.Wait
            }));

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, delivery) => OnReceivedAsync(session, delivery, sessionCts.Token);

        var consumerTag = await channel.BasicConsumeAsync(
            queue: _topology.Queue, autoAck: false, consumer: consumer, cancellationToken: stoppingToken);

        _logger.LogInformation(
            "Consuming {Queue} (prefetch={Prefetch}, concurrency={Concurrency}, retries={Retries}) as {ConsumerTag}",
            _topology.Queue, _options.PrefetchCount, _options.MaxConcurrency, _topology.MaxRetryAttempts, consumerTag);

        var workers = Enumerable.Range(1, _options.MaxConcurrency)
            .Select(workerId => Task.Run(() => WorkerLoopAsync(session, workerId, processingCts.Token), CancellationToken.None))
            .ToArray();

        var stopSignal = Task.Delay(Timeout.Infinite, sessionCts.Token);
        var finished = await Task.WhenAny(stopSignal, channelLost.Task);
        var outcome = finished == channelLost.Task ? SessionOutcome.ChannelLost : SessionOutcome.Stopped;

        // ---- Graceful shutdown của phiên ----
        session.Draining = true;
        await sessionCts.CancelAsync();

        if (outcome == SessionOutcome.Stopped && channel.IsOpen)
        {
            try
            {
                await channel.BasicCancelAsync(consumerTag, noWait: false, CancellationToken.None);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "basic.cancel failed for {ConsumerTag}", consumerTag);
            }
        }

        session.Buffer.Writer.TryComplete();

        try
        {
            await Task.WhenAll(workers).WaitAsync(_options.ShutdownTimeout, CancellationToken.None);
        }
        catch (TimeoutException)
        {
            _logger.LogWarning(
                "In-flight messages on {Queue} did not finish within {Timeout}; cancelling them (they will be redelivered)",
                _topology.Queue, _options.ShutdownTimeout);
            await processingCts.CancelAsync();
            try
            {
                await Task.WhenAll(workers).WaitAsync(TimeSpan.FromSeconds(5), CancellationToken.None);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Workers did not stop cleanly");
            }
        }

        if (channel.IsOpen)
        {
            try
            {
                // Đóng channel => mọi bản tin chưa ACK được broker trả về queue cho consumer khác.
                await channel.CloseAsync(CancellationToken.None);
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Error closing consumer channel");
            }
        }

        return outcome;
    }

    private static async Task OnReceivedAsync(ConsumerSession session, BasicDeliverEventArgs delivery, CancellationToken cancellationToken)
    {
        // Body thuộc buffer được thuê (pooled) và chỉ hợp lệ trong phạm vi callback => PHẢI copy.
        var inbound = new InboundMessage(
            delivery.DeliveryTag,
            delivery.Redelivered,
            delivery.Body.ToArray(),
            new BasicProperties(delivery.BasicProperties),
            delivery.Exchange,
            delivery.RoutingKey);

        try
        {
            // Chặn dispatcher khi buffer đầy => backpressure.
            await session.Buffer.Writer.WriteAsync(inbound, cancellationToken);
        }
        catch (Exception ex) when (ex is OperationCanceledException or ChannelClosedException)
        {
            // Không ACK => khi channel đóng, broker tự trả bản tin về queue.
        }
    }

    private async Task WorkerLoopAsync(ConsumerSession session, int workerId, CancellationToken processingToken)
    {
        await foreach (var message in session.Buffer.Reader.ReadAllAsync(CancellationToken.None))
        {
            if (session.Draining)
            {
                // Bản tin đã prefetch nhưng chưa bắt đầu: trả lại ngay để instance khác xử lý.
                await SettleAsync(session, message, ack: false, requeue: true);
                continue;
            }

            try
            {
                await ProcessMessageAsync(session, message, workerId, processingToken);
            }
            catch (Exception ex)
            {
                // Không bao giờ để worker chết – một bản tin lỗi không được làm sập cả pool.
                _logger.LogCritical(ex, "Unhandled error in worker {WorkerId} for {Queue}", workerId, _topology.Queue);
                await SettleAsync(session, message, ack: false, requeue: true);
            }
        }
    }

    private async Task ProcessMessageAsync(
        ConsumerSession session, InboundMessage inbound, int workerId, CancellationToken processingToken)
    {
        var context = BuildContext(inbound);
        using var correlationScope = CorrelationContext.BeginScope(context.CorrelationId);
        using var logScope = _logger.BeginScope(new Dictionary<string, object?>
        {
            ["CorrelationId"] = context.CorrelationId,
            ["MessageId"] = context.MessageId,
            ["MessageType"] = context.MessageType,
            ["Queue"] = _topology.Queue,
            ["RetryCount"] = context.RetryCount,
            ["WorkerId"] = workerId
        });

        var localLamport = _lamportClock.Witness(context.LamportTimestamp);

        TMessage message;
        try
        {
            message = MessageSerializer.Deserialize<TMessage>(inbound.Body.Span)
                      ?? throw new JsonException("Message body deserialized to null");
        }
        catch (JsonException ex)
        {
            await DeadLetterAsync(session, inbound, context, null,
                new NonRetryableMessageException($"Cannot deserialize {typeof(TMessage).Name}: {ex.Message}", ex));
            return;
        }

        var stopwatch = Stopwatch.StartNew();
        try
        {
            await using var scope = _scopeFactory.CreateAsyncScope();
            var handler = scope.ServiceProvider.GetRequiredService<IMessageHandler<TMessage>>();
            await handler.HandleAsync(message, context, processingToken);

            await SettleAsync(session, inbound, ack: true);
            _logger.LogInformation(
                "Processed {MessageType} in {ElapsedMs} ms (lamport recv={RemoteLamport} local={LocalLamport}, redelivered={Redelivered})",
                context.MessageType, stopwatch.ElapsedMilliseconds, context.LamportTimestamp, localLamport, context.Redelivered);
        }
        catch (OperationCanceledException) when (processingToken.IsCancellationRequested)
        {
            _logger.LogWarning("Processing of {MessageId} aborted by shutdown; returning it to the queue", context.MessageId);
            await SettleAsync(session, inbound, ack: false, requeue: true);
        }
        catch (NonRetryableMessageException ex)
        {
            await DeadLetterAsync(session, inbound, context, message, ex);
        }
        catch (Exception ex)
        {
            await RetryOrDeadLetterAsync(session, inbound, context, message, ex);
        }
    }

    private async Task RetryOrDeadLetterAsync(
        ConsumerSession session, InboundMessage inbound, MessageContext context, TMessage message, Exception exception)
    {
        if (context.RetryCount >= _topology.MaxRetryAttempts)
        {
            await DeadLetterAsync(session, inbound, context, message, exception);
            return;
        }

        var attempt = context.RetryCount + 1;
        var delayMs = _topology.RetryDelaysMs[attempt - 1];
        var properties = CloneProperties(inbound.Properties);
        properties.Headers![MessageHeaders.RetryCount] = attempt;
        properties.Headers[MessageHeaders.LastError] = Truncate($"{exception.GetType().Name}: {exception.Message}");

        try
        {
            // Publish (có confirm) sang retry queue TRƯỚC, rồi mới ACK bản gốc: nếu crash ở giữa
            // ta có thể bị trùng (at-least-once) nhưng không bao giờ mất bản tin.
            await _publisher.PublishRawAsync(
                exchange: string.Empty,
                routingKey: _topology.RetryQueue(attempt),
                properties: properties,
                body: inbound.Body,
                mandatory: true,
                cancellationToken: CancellationToken.None);

            await SettleAsync(session, inbound, ack: true);

            _logger.LogWarning(exception,
                "Processing {MessageId} failed; scheduled retry {Attempt}/{MaxAttempts} in {DelayMs} ms",
                context.MessageId, attempt, _topology.MaxRetryAttempts, delayMs);
        }
        catch (Exception publishException)
        {
            _logger.LogError(publishException,
                "Could not schedule retry for {MessageId}; requeueing it (delivery-limit protects against loops)",
                context.MessageId);
            await SettleAsync(session, inbound, ack: false, requeue: true);
        }
    }

    private async Task DeadLetterAsync(
        ConsumerSession session, InboundMessage inbound, MessageContext context, TMessage? message, Exception exception)
    {
        var properties = CloneProperties(inbound.Properties);
        properties.Headers![MessageHeaders.LastError] = Truncate($"{exception.GetType().Name}: {exception.Message}");
        properties.Headers[MessageHeaders.FailedAtUtc] = _timeProvider.GetUtcNow().ToString("O");
        properties.Headers[MessageHeaders.OriginalQueue] = _topology.Queue;

        var parked = false;
        try
        {
            await _publisher.PublishRawAsync(
                _topology.DeadLetterExchange, _topology.DeadLetterQueue, properties, inbound.Body,
                mandatory: true, CancellationToken.None);
            parked = true;
        }
        catch (Exception publishException)
        {
            _logger.LogError(publishException,
                "Could not publish {MessageId} to {DeadLetterQueue}; falling back to broker dead-lettering",
                context.MessageId, _topology.DeadLetterQueue);
        }

        if (message is not null)
        {
            await InvokeDeadLetterHandlerAsync(message, context, exception);
        }

        // Nếu đã đỗ vào DLQ thành công => ACK; nếu không => reject (requeue=false) để broker
        // dead-letter qua x-dead-letter-exchange đã cấu hình trên queue chính.
        await SettleAsync(session, inbound, ack: parked, requeue: false);

        _logger.LogError(exception,
            "Message {MessageId} dead-lettered to {DeadLetterQueue} after {RetryCount} retries",
            context.MessageId, _topology.DeadLetterQueue, context.RetryCount);
    }

    private async Task InvokeDeadLetterHandlerAsync(TMessage message, MessageContext context, Exception exception)
    {
        try
        {
            await using var scope = _scopeFactory.CreateAsyncScope();
            var handler = scope.ServiceProvider.GetService<IDeadLetterHandler<TMessage>>();
            if (handler is null)
            {
                return;
            }

            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            await handler.OnDeadLetteredAsync(message, context, exception, timeout.Token);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Dead-letter handler failed for {MessageId}", context.MessageId);
        }
    }

    private async Task SettleAsync(ConsumerSession session, InboundMessage inbound, bool ack, bool requeue = false)
    {
        await session.SettleLock.WaitAsync();
        try
        {
            if (!session.Channel.IsOpen)
            {
                _logger.LogWarning(
                    "Channel closed before settling delivery {DeliveryTag}; broker will redeliver it", inbound.DeliveryTag);
                return;
            }

            if (ack)
            {
                await session.Channel.BasicAckAsync(inbound.DeliveryTag, multiple: false);
            }
            else
            {
                await session.Channel.BasicNackAsync(inbound.DeliveryTag, multiple: false, requeue: requeue);
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to {Action} delivery {DeliveryTag}; broker will redeliver it",
                ack ? "ack" : "nack", inbound.DeliveryTag);
        }
        finally
        {
            session.SettleLock.Release();
        }
    }

    private MessageContext BuildContext(InboundMessage inbound)
    {
        var properties = inbound.Properties;
        var headers = properties.Headers;

        var correlationId = properties.CorrelationId ?? AmqpHeaderReader.GetString(headers, MessageHeaders.CorrelationId);
        if (!CorrelationContext.IsValid(correlationId))
        {
            correlationId = CorrelationContext.NewId();
        }

        var messageId = string.IsNullOrWhiteSpace(properties.MessageId)
            ? Convert.ToHexString(SHA256.HashData(inbound.Body.Span))[..32] // fallback xác định theo nội dung
            : properties.MessageId;

        DateTimeOffset? sentAt = properties.IsTimestampPresent()
            ? DateTimeOffset.FromUnixTimeSeconds(properties.Timestamp.UnixTime)
            : null;

        return new MessageContext(
            MessageId: messageId,
            CorrelationId: correlationId!,
            CausationId: AmqpHeaderReader.GetString(headers, MessageHeaders.CausationId),
            MessageType: properties.Type,
            RetryCount: (int)AmqpHeaderReader.GetInt64(headers, MessageHeaders.RetryCount),
            LamportTimestamp: AmqpHeaderReader.GetInt64(headers, MessageHeaders.LamportTimestamp),
            Redelivered: inbound.Redelivered,
            SentAtUtc: sentAt,
            Queue: _topology.Queue);
    }

    private static BasicProperties CloneProperties(BasicProperties source)
    {
        var clone = new BasicProperties(source)
        {
            Headers = source.Headers is null
                ? new Dictionary<string, object?>()
                : new Dictionary<string, object?>(source.Headers)
        };
        return clone;
    }

    private static string Truncate(string value) =>
        value.Length <= MaxErrorHeaderLength ? value : value[..MaxErrorHeaderLength];

    private sealed record InboundMessage(
        ulong DeliveryTag,
        bool Redelivered,
        ReadOnlyMemory<byte> Body,
        BasicProperties Properties,
        string Exchange,
        string RoutingKey);

    private sealed class ConsumerSession(IChannel channel, Channel<InboundMessage> buffer)
    {
        public IChannel Channel { get; } = channel;

        public Channel<InboundMessage> Buffer { get; } = buffer;

        /// <summary>Tuần tự hóa ack/nack từ nhiều worker trên cùng một channel.</summary>
        public SemaphoreSlim SettleLock { get; } = new(1, 1);

        public volatile bool Draining;
    }
}
