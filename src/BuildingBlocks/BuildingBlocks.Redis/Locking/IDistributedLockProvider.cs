namespace BuildingBlocks.Redis.Locking;

/// <summary>
/// Khóa phân tán (mutual exclusion giữa các TIẾN TRÌNH trên các máy khác nhau).
/// </summary>
public interface IDistributedLockProvider
{
    /// <summary>
    /// Thử chiếm khóa trên <paramref name="resource"/>.
    /// </summary>
    /// <param name="resource">Tên tài nguyên logic, vd <c>order:{orderId}</c>.</param>
    /// <param name="leaseTime">TTL của khóa – nếu tiến trình giữ khóa chết, khóa tự hết hạn (tránh deadlock).</param>
    /// <param name="waitTime">Thời gian tối đa chờ khóa được giải phóng.</param>
    /// <returns><c>null</c> nếu không chiếm được trong <paramref name="waitTime"/>.</returns>
    Task<IDistributedLockHandle?> TryAcquireAsync(
        string resource, TimeSpan leaseTime, TimeSpan waitTime, CancellationToken cancellationToken = default);
}

public interface IDistributedLockHandle : IAsyncDisposable
{
    string Resource { get; }

    /// <summary>Token ngẫu nhiên định danh người giữ khóa (chỉ người giữ token mới gia hạn / giải phóng được).</summary>
    string Token { get; }

    /// <summary>
    /// Bị hủy khi khóa bị mất (gia hạn thất bại, Redis mất kết nối quá lâu, GC pause dài...).
    /// Mọi thao tác ghi trong vùng găng phải liên kết với token này và vẫn cần cơ chế
    /// fencing ở tầng lưu trữ (optimistic concurrency) vì khóa dựa trên lease KHÔNG tuyệt đối an toàn.
    /// </summary>
    CancellationToken LockLost { get; }
}

public sealed class DistributedLockOptions
{
    public const string SectionName = "DistributedLock";

    /// <summary>Tiền tố key theo quy ước đặt tên có cấu trúc: {app}:lock:{resource}.</summary>
    public string KeyPrefix { get; set; } = "dos:lock:";

    /// <summary>Gia hạn khi đã trôi qua 1/N lease.</summary>
    public int RenewalDivisor { get; set; } = 3;

    public TimeSpan MinRetryDelay { get; set; } = TimeSpan.FromMilliseconds(50);

    public TimeSpan MaxRetryDelay { get; set; } = TimeSpan.FromMilliseconds(250);
}
