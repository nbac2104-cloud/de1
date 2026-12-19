using System.ComponentModel.DataAnnotations;

namespace BuildingBlocks.Messaging.Configuration;

public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMq";

    [Required]
    public string HostName { get; set; } = "localhost";

    [Range(1, 65535)]
    public int Port { get; set; } = 5672;

    [Required]
    public string VirtualHost { get; set; } = "/";

    [Required]
    public string UserName { get; set; } = "guest";

    [Required]
    public string Password { get; set; } = "guest";

    /// <summary>Tên hiển thị trên RabbitMQ Management UI – giúp nhận diện instance nào đang kết nối.</summary>
    public string? ClientProvidedName { get; set; }

    /// <summary>Số channel tối đa dùng để publish song song (mỗi channel có confirm tracking riêng).</summary>
    [Range(1, 64)]
    public int PublisherChannelPoolSize { get; set; } = 4;

    /// <summary>Thời gian tối đa chờ broker ACK một bản tin (Publisher Confirms).</summary>
    public TimeSpan PublishConfirmTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Số lần thử kết nối ban đầu (sau khi đã kết nối, client tự động recovery).</summary>
    [Range(1, 100)]
    public int InitialConnectRetryCount { get; set; } = 10;

    public TimeSpan InitialConnectRetryBaseDelay { get; set; } = TimeSpan.FromSeconds(1);

    public TimeSpan NetworkRecoveryInterval { get; set; } = TimeSpan.FromSeconds(5);

    public TimeSpan RequestedHeartbeat { get; set; } = TimeSpan.FromSeconds(30);
}

/// <summary>Cấu hình runtime cho một consumer (bind theo named options = tên queue).</summary>
public sealed class ConsumerOptions
{
    /// <summary>
    /// QoS prefetch: số bản tin chưa ACK tối đa broker đẩy cho channel này.
    /// Đây là cơ chế Backpressure phía broker – consumer chậm sẽ không bị "ngập" bản tin.
    /// </summary>
    [Range(1, 1000)]
    public int PrefetchCount { get; set; } = 16;

    /// <summary>Số worker task xử lý song song trong một tiến trình (Worker Pool).</summary>
    [Range(1, 256)]
    public int MaxConcurrency { get; set; } = 4;

    /// <summary>Thời gian chờ các bản tin đang xử lý hoàn tất khi Graceful Shutdown.</summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(25);

    /// <summary>Thời gian chờ trước khi khởi tạo lại phiên consume khi channel bị đóng bất thường.</summary>
    public TimeSpan ChannelRestartDelay { get; set; } = TimeSpan.FromSeconds(3);
}
