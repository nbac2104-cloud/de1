using BuildingBlocks.Contracts.Orders;

namespace BuildingBlocks.Contracts.Notifications;

/// <summary>Payload đẩy tới client qua SignalR.</summary>
public sealed record OrderStatusNotification(
    Guid OrderId,
    string CustomerId,
    OrderStatus PreviousStatus,
    OrderStatus Status,
    long Version,
    string? Reason,
    DateTimeOffset ChangedAtUtc,
    string CorrelationId,
    Guid EventId);

/// <summary>Hợp đồng giữa SignalR Hub và client (tên hub path, method, group).</summary>
public static class OrderNotificationHubContract
{
    public const string Path = "/hubs/orders";

    // Server -> Client
    public const string OrderStatusChanged = nameof(IOrderNotificationClient.OrderStatusChanged);

    // Client -> Server
    public const string SubscribeToOrder = "SubscribeToOrder";
    public const string UnsubscribeFromOrder = "UnsubscribeFromOrder";
    public const string SubscribeToCustomer = "SubscribeToCustomer";
    public const string UnsubscribeFromCustomer = "UnsubscribeFromCustomer";

    public static string OrderGroup(Guid orderId) => $"order:{orderId:N}";

    public static string CustomerGroup(string customerId) => $"customer:{customerId.Trim().ToLowerInvariant()}";
}

/// <summary>Strongly-typed client interface cho Hub&lt;T&gt;.</summary>
public interface IOrderNotificationClient
{
    Task OrderStatusChanged(OrderStatusNotification notification);
}
