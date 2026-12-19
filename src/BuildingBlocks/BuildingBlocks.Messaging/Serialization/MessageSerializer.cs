using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace BuildingBlocks.Messaging.Serialization;

public static class MessageSerializer
{
    public static readonly JsonSerializerOptions Options = CreateOptions();

    public const string ContentType = "application/json";

    public static byte[] Serialize<T>(T message) => JsonSerializer.SerializeToUtf8Bytes(message, Options);

    /// <exception cref="JsonException">Payload sai schema (thiếu trường <c>required</c>, sai kiểu...).</exception>
    public static T? Deserialize<T>(ReadOnlySpan<byte> body) => JsonSerializer.Deserialize<T>(body, Options);

    private static JsonSerializerOptions CreateOptions()
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
        };
        options.Converters.Add(new JsonStringEnumConverter());
        return options;
    }
}

/// <summary>
/// Đọc giá trị header AMQP. Lưu ý: chuỗi gửi đi sẽ quay về dưới dạng <c>byte[]</c> (AMQP longstr),
/// số nguyên có thể là int/long tùy client phía gửi.
/// </summary>
public static class AmqpHeaderReader
{
    public static string? GetString(IDictionary<string, object?>? headers, string key)
    {
        if (headers is null || !headers.TryGetValue(key, out var value) || value is null)
        {
            return null;
        }

        return value switch
        {
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            string text => text,
            _ => Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture)
        };
    }

    public static long GetInt64(IDictionary<string, object?>? headers, string key, long defaultValue = 0)
    {
        if (headers is null || !headers.TryGetValue(key, out var value) || value is null)
        {
            return defaultValue;
        }

        return value switch
        {
            long l => l,
            int i => i,
            short s => s,
            byte b => b,
            uint ui => ui,
            ulong ul => (long)ul,
            byte[] bytes when long.TryParse(Encoding.UTF8.GetString(bytes), out var parsed) => parsed,
            string text when long.TryParse(text, out var parsed) => parsed,
            _ => defaultValue
        };
    }
}
