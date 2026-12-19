using BuildingBlocks.Messaging.Connection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace BuildingBlocks.Messaging.Topology;

/// <summary>Tập topology mà service này cần đảm bảo tồn tại (vai trò producer).</summary>
public sealed class TopologyRegistry
{
    private readonly List<ConsumerTopology> _topologies = [];

    public IReadOnlyList<ConsumerTopology> Topologies => _topologies;

    public void Add(ConsumerTopology topology)
    {
        if (!_topologies.Contains(topology))
        {
            _topologies.Add(topology);
        }
    }
}

/// <summary>
/// Khai báo topology lúc khởi động (trước khi nhận HTTP request) để publish đầu tiên không bị unroutable.
/// </summary>
internal sealed class RabbitMqTopologyInitializer(
    TopologyRegistry registry,
    IRabbitMqConnectionProvider connectionProvider,
    ILogger<RabbitMqTopologyInitializer> logger) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (registry.Topologies.Count == 0)
        {
            return;
        }

        var connection = await connectionProvider.GetConnectionAsync(cancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

        foreach (var topology in registry.Topologies)
        {
            await RabbitMqTopology.DeclareConsumerTopologyAsync(channel, topology, cancellationToken);
            logger.LogInformation(
                "Declared topology {Exchange} --[{RoutingKey}]--> {Queue} (+{RetryCount} retry queues, DLQ {DeadLetterQueue})",
                topology.Exchange, topology.RoutingKey, topology.Queue, topology.MaxRetryAttempts, topology.DeadLetterQueue);
        }

        await channel.CloseAsync(cancellationToken);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
