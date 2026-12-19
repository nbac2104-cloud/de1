namespace BuildingBlocks.Contracts.Orders;

/// <summary>Một dòng sản phẩm trong đơn hàng (dùng chung cho REST response và Integration Event).</summary>
public sealed record OrderItemDto(
    string ProductId,
    string ProductName,
    int Quantity,
    decimal UnitPrice)
{
    public decimal LineTotal => Quantity * UnitPrice;
}

/// <summary>Payload của <c>POST /orders</c>.</summary>
public sealed record CreateOrderRequest(
    string CustomerId,
    string CustomerName,
    IReadOnlyList<CreateOrderItemRequest> Items);

public sealed record CreateOrderItemRequest(
    string ProductId,
    string ProductName,
    int Quantity,
    decimal UnitPrice);

/// <summary>Read model trả về cho client.</summary>
public sealed record OrderDto(
    Guid Id,
    string CustomerId,
    string CustomerName,
    OrderStatus Status,
    long Version,
    decimal TotalAmount,
    IReadOnlyList<OrderItemDto> Items,
    string? FailureReason,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    string CorrelationId);

/// <summary>Bản tóm tắt đơn hàng cho danh sách (không kèm items để giảm payload).</summary>
public sealed record OrderSummaryDto(
    Guid Id,
    string CustomerId,
    string CustomerName,
    OrderStatus Status,
    long Version,
    decimal TotalAmount,
    int ItemCount,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc);

public sealed record PagedResult<T>(
    IReadOnlyList<T> Items,
    int Page,
    int PageSize,
    long TotalCount)
{
    public int TotalPages => PageSize == 0 ? 0 : (int)Math.Ceiling(TotalCount / (double)PageSize);
}
