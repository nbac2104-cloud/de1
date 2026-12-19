using System.Text.RegularExpressions;

namespace BuildingBlocks.Core.Correlation;

/// <summary>
/// Lưu Correlation ID của luồng xử lý hiện tại trong <see cref="AsyncLocal{T}"/> – tự động "chảy" theo
/// async/await mà không cần truyền tham số thủ công qua mọi tầng.
/// Nguồn giá trị: HTTP header <c>X-Correlation-ID</c> (API) hoặc AMQP property <c>correlation_id</c> (consumer).
/// </summary>
public static partial class CorrelationContext
{
    public const int MaxLength = 128;

    private static readonly AsyncLocal<string?> CurrentValue = new();

    public static string? Current => CurrentValue.Value;

    public static string NewId() => Guid.NewGuid().ToString("N");

    /// <summary>
    /// Chỉ chấp nhận ký tự an toàn & độ dài giới hạn – tránh header injection / log forging
    /// khi giá trị đến từ client không tin cậy.
    /// </summary>
    public static bool IsValid(string? value) =>
        !string.IsNullOrWhiteSpace(value) && value.Length <= MaxLength && SafePattern().IsMatch(value);

    /// <summary>Đặt correlation id cho phạm vi hiện tại; Dispose để khôi phục giá trị trước đó.</summary>
    public static IDisposable BeginScope(string correlationId)
    {
        var previous = CurrentValue.Value;
        CurrentValue.Value = correlationId;
        return new RestoreScope(previous);
    }

    [GeneratedRegex("^[A-Za-z0-9._:\\-]+$", RegexOptions.CultureInvariant)]
    private static partial Regex SafePattern();

    private sealed class RestoreScope(string? previous) : IDisposable
    {
        private bool _disposed;

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            CurrentValue.Value = previous;
            _disposed = true;
        }
    }
}
