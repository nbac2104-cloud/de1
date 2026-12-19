using System.Text.Json.Serialization;

namespace BuildingBlocks.Contracts.Orders;

/// <summary>
/// Vòng đời đơn hàng: Pending -> Processing -> Completed | Failed.
/// Serialize dạng string để hợp đồng ổn định khi thêm giá trị mới (Openness / versioning).
/// </summary>
[JsonConverter(typeof(JsonStringEnumConverter<OrderStatus>))]
public enum OrderStatus
{
    Pending = 0,
    Processing = 1,
    Completed = 2,
    Failed = 3
}
