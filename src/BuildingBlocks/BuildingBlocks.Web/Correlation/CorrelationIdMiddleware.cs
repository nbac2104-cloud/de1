using BuildingBlocks.Contracts.Messaging;
using BuildingBlocks.Core.Correlation;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace BuildingBlocks.Web.Correlation;

/// <summary>
/// Đảm bảo MỌI request có Correlation ID:
/// <list type="bullet">
///   <item>Nhận từ header <c>X-Correlation-ID</c> nếu hợp lệ, ngược lại sinh mới.</item>
///   <item>Ghi lại vào request header (để YARP chuyển tiếp xuống service phía sau),
///         response header (để client đối chiếu), AsyncLocal context và logging scope.</item>
/// </list>
/// </summary>
public sealed class CorrelationIdMiddleware(RequestDelegate next, ILogger<CorrelationIdMiddleware> logger)
{
    public const string HttpContextItemKey = "CorrelationId";

    public async Task InvokeAsync(HttpContext context)
    {
        var incoming = context.Request.Headers[HttpHeaderNames.CorrelationId].ToString();
        var correlationId = CorrelationContext.IsValid(incoming) ? incoming : CorrelationContext.NewId();

        if (!string.IsNullOrEmpty(incoming) && incoming != correlationId)
        {
            logger.LogWarning("Rejected invalid inbound correlation id; generated {CorrelationId}", correlationId);
        }

        context.Request.Headers[HttpHeaderNames.CorrelationId] = correlationId;
        context.Items[HttpContextItemKey] = correlationId;
        context.TraceIdentifier = correlationId;
        context.Response.OnStarting(() =>
        {
            context.Response.Headers[HttpHeaderNames.CorrelationId] = correlationId;
            return Task.CompletedTask;
        });

        using var correlationScope = CorrelationContext.BeginScope(correlationId);
        using var logScope = logger.BeginScope(new Dictionary<string, object> { ["CorrelationId"] = correlationId });
        await next(context);
    }
}

public static class HttpContextCorrelationExtensions
{
    public static string GetCorrelationId(this HttpContext context) =>
        context.Items.TryGetValue(CorrelationIdMiddleware.HttpContextItemKey, out var value) && value is string id
            ? id
            : CorrelationContext.Current ?? context.TraceIdentifier;
}
