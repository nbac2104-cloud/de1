using BuildingBlocks.Core.Clocks;
using BuildingBlocks.Messaging.Abstractions;
using BuildingBlocks.Messaging.Configuration;
using BuildingBlocks.Messaging.Connection;
using BuildingBlocks.Messaging.Consuming;
using BuildingBlocks.Messaging.Publishing;
using BuildingBlocks.Messaging.Topology;
using BuildingBlocks.Messaging.Resilience;
using BuildingBlocks.Messaging.Health;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace BuildingBlocks.Messaging;

public static class MessagingServiceCollectionExtensions
{
    /// <summary>Đăng ký connection, publisher (Publisher Confirms) và Lamport clock.</summary>
    public static IServiceCollection AddRabbitMqMessaging(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<RabbitMqOptions>()
            .Bind(configuration.GetSection(RabbitMqOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();

        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<LamportClock>();
        services.TryAddSingleton<IRabbitMqConnectionProvider, RabbitMqConnectionProvider>();
        services.TryAddSingleton<RabbitMqPublisher>();
        services.TryAddSingleton<IMessagePublisher>(sp => sp.GetRequiredService<RabbitMqPublisher>());
        services.TryAddSingleton<IRawMessagePublisher>(sp => sp.GetRequiredService<RabbitMqPublisher>());
        services.AddOptions<ResilienceOptions>().Bind(configuration.GetSection(ResilienceOptions.SectionName));
        services.TryAddSingleton<IResilienceExecutor, PollyResilienceExecutor>();

        if (services.All(d => d.ServiceType != typeof(TopologyRegistry)))
        {
            services.AddSingleton(new TopologyRegistry());
            // Đăng ký initializer TRƯỚC các consumer => topology sẵn sàng trước khi consume/publish.
            services.AddHostedService<RabbitMqTopologyInitializer>();
        }

        return services;
    }

    /// <summary>Đảm bảo topology tồn tại lúc khởi động (dùng cho producer).</summary>
    public static IServiceCollection AddRabbitMqTopology(this IServiceCollection services, params ConsumerTopology[] topologies)
    {
        var registry = (TopologyRegistry?)services
                           .FirstOrDefault(d => d.ServiceType == typeof(TopologyRegistry))?.ImplementationInstance
                       ?? throw new InvalidOperationException($"Call {nameof(AddRabbitMqMessaging)} first.");

        foreach (var topology in topologies)
        {
            registry.Add(topology);
        }

        return services;
    }

    /// <summary>Đăng ký một consumer (BackgroundService) + handler (scoped) cho loại bản tin.</summary>
    public static IServiceCollection AddRabbitMqConsumer<TMessage, THandler>(
        this IServiceCollection services,
        ConsumerTopology topology,
        IConfiguration? consumerConfiguration = null)
        where TMessage : class
        where THandler : class, IMessageHandler<TMessage>
    {
        services.AddScoped<IMessageHandler<TMessage>, THandler>();

        var optionsBuilder = services.AddOptions<ConsumerOptions>(topology.Queue);
        if (consumerConfiguration is not null)
        {
            optionsBuilder.Bind(consumerConfiguration);
        }

        optionsBuilder.ValidateDataAnnotations().ValidateOnStart();

        services.AddHostedService(sp => ActivatorUtilities.CreateInstance<RabbitMqConsumer<TMessage>>(sp, topology));
        return services;
    }

    public static IHealthChecksBuilder AddRabbitMqHealthCheck(
        this IHealthChecksBuilder checks,
        string name = "rabbitmq")
        => checks.AddCheck<RabbitMqHealthCheck>(name, tags: ["ready"]);
}
