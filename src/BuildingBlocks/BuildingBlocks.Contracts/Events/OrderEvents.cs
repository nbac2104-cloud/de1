using BuildingBlocks.Contracts.Orders;

namespace BuildingBlocks.Contracts.Events;

/// <summary>
/// Phát bởi Order.API ngay sau khi đơn hàng được lưu ở trạng thái Pending.
/// Order.Worker tiêu thụ để xử lý bất đồng bộ.
/// </summary>
[MessageName("orders.order-created.v1")]
public sealed record OrderCreatedEvent : IntegrationEvent
{
    public required Guid OrderId { get; init; }
    public required string CustomerId { get; init; }
    public required string CustomerName { get; init; }
    public required IReadOnlyList<OrderItemDto> Items { get; init; }
    public required decimal TotalAmount { get; init; }
    public required DateTimeOffset CreatedAtUtc { get; init; }

    /// <summary>Version của aggregate tại thời điểm phát (luôn = 1 với sự kiện tạo).</summary>
    public required long Version { get; init; }
}

/// <summary>
/// Phát bởi Order.Worker mỗi khi đơn hàng chuyển trạng thái.
/// <see cref="Version"/> là đồng hồ logic theo từng đơn hàng (per-aggregate sequence number):
/// tăng đơn điệu mỗi lần chuyển trạng thái => consumer dùng để loại bỏ sự kiện đến trễ / trùng lặp.
/// </summary>
[MessageName("orders.order-status-changed.v1")]
public sealed record OrderStatusChangedEvent : IntegrationEvent
{
    public required Guid OrderId { get; init; }
    public required string CustomerId { get; init; }
    public required OrderStatus PreviousStatus { get; init; }
    public required OrderStatus Status { get; init; }
    public required long Version { get; init; }
    public string? Reason { get; init; }
    public required DateTimeOffset ChangedAtUtc { get; init; }
}
