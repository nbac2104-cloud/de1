namespace BuildingBlocks.Core.Clocks;

/// <summary>
/// Đồng hồ logic Lamport (Lamport, 1978) – thread-safe, lock-free.
/// <list type="bullet">
///   <item>Sự kiện nội bộ / trước khi gửi message: <c>C = C + 1</c> (<see cref="Tick"/>), gắn C vào header.</item>
///   <item>Khi nhận message mang timestamp T: <c>C = max(C, T) + 1</c> (<see cref="Witness"/>).</item>
/// </list>
/// Đảm bảo: nếu a → b (happened-before) thì L(a) &lt; L(b). Dùng để quan sát/ghi log thứ tự nhân quả
/// giữa các service. Thứ tự nghiệp vụ của một đơn hàng được đảm bảo bằng <c>Order.Version</c>
/// (per-aggregate sequence), vì Lamport không cho chiều ngược lại (L(a) &lt; L(b) không suy ra a → b).
/// </summary>
public sealed class LamportClock
{
    private long _time;

    public LamportClock(long initial = 0) => _time = initial;

    public long Current => Interlocked.Read(ref _time);

    public long Tick() => Interlocked.Increment(ref _time);

    public long Witness(long receivedTimestamp)
    {
        while (true)
        {
            var current = Interlocked.Read(ref _time);
            var next = Math.Max(current, receivedTimestamp) + 1;
            if (Interlocked.CompareExchange(ref _time, next, current) == current)
            {
                return next;
            }
        }
    }
}
