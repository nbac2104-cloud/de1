using BuildingBlocks.Messaging.Abstractions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;
using Polly.Retry;
using Polly.Timeout;

namespace BuildingBlocks.Messaging.Resilience;

public sealed class ResilienceOptions
{
    public const string SectionName = "Resilience";
    public int RetryCount { get; set; } = 3;
    public TimeSpan InitialDelay { get; set; } = TimeSpan.FromMilliseconds(200);
    public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(10);
}

public sealed class PollyResilienceExecutor : IResilienceExecutor
{
    private readonly ResiliencePipeline _pipeline;

    public PollyResilienceExecutor(IOptions<ResilienceOptions> options, ILogger<PollyResilienceExecutor> logger)
    {
        var value = options.Value;
        _pipeline = new ResiliencePipelineBuilder()
            .AddRetry(new RetryStrategyOptions
            {
                MaxRetryAttempts = value.RetryCount,
                Delay = value.InitialDelay,
                BackoffType = DelayBackoffType.Exponential,
                UseJitter = true,
                ShouldHandle = new PredicateBuilder().Handle<Exception>(ex =>
                    ex is not OperationCanceledException &&
                    ex is not NonRetryableMessageException)
                ,
                OnRetry = args =>
                {
                    logger.LogWarning(args.Outcome.Exception,
                        "Transient operation failed. Retry {Attempt} in {Delay}",
                        args.AttemptNumber, args.RetryDelay);
                    return default;
                }
            })
            .AddTimeout(new TimeoutStrategyOptions
            {
                Timeout = value.Timeout
            })
            .Build();
    }

    public Task ExecuteAsync(Func<CancellationToken, Task> action, CancellationToken cancellationToken = default)
        => _pipeline.ExecuteAsync(async (CancellationToken ct) =>
        {
            await action(ct);
        }, cancellationToken).AsTask();

    public Task<T> ExecuteAsync<T>(Func<CancellationToken, Task<T>> action, CancellationToken cancellationToken = default)
        => _pipeline.ExecuteAsync(async (CancellationToken ct) => await action(ct), cancellationToken).AsTask();
}
