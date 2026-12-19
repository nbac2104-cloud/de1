using System.Text;
using BuildingBlocks.Messaging.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace BuildingBlocks.Persistence.Outbox;

public sealed class OutboxPublisherWorker : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IRawMessagePublisher _publisher;
    private readonly OutboxPublisherOptions _options;
    private readonly ILogger<OutboxPublisherWorker> _logger;

    public OutboxPublisherWorker(
        IServiceScopeFactory scopeFactory,
        IRawMessagePublisher publisher,
        IOptions<OutboxPublisherOptions> options,
        ILogger<OutboxPublisherWorker> logger)
    {
        _scopeFactory = scopeFactory;
        _publisher = publisher;
        _options = options.Value;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var scope = _scopeFactory.CreateAsyncScope();
                var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
                var messages = await store.ClaimPendingAsync(
                    _options.BatchSize, _options.LockDuration, stoppingToken);

                foreach (var message in messages)
                {
                    try
                    {
                        var properties = new BasicProperties
                        {
                            MessageId = message.Id.ToString("N"),
                            CorrelationId = message.CorrelationId,
                            Type = message.MessageType,
                            ContentType = "application/json",
                            ContentEncoding = "utf-8",
                            DeliveryMode = DeliveryModes.Persistent,
                            Headers = new Dictionary<string, object?>
                            {
                                ["x-correlation-id"] = message.CorrelationId,
                                ["x-causation-id"] = message.CausationId
                            }
                        };

                        await _publisher.PublishRawAsync(
                            message.Exchange,
                            message.RoutingKey,
                            properties,
                            Encoding.UTF8.GetBytes(message.Payload),
                            true,
                            stoppingToken);
                        await store.MarkProcessedAsync(message.Id, stoppingToken);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning(ex, "Failed to publish outbox message {OutboxMessageId}", message.Id);
                        await store.MarkFailedAsync(message.Id, ex.Message, stoppingToken);
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Outbox publisher iteration failed");
            }

            await Task.Delay(_options.PollInterval, stoppingToken);
        }
    }
}
