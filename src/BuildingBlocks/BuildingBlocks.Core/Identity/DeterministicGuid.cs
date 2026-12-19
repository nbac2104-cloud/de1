using System.Security.Cryptography;
using System.Text;

namespace BuildingBlocks.Core.Identity;

/// <summary>
/// Sinh GUID xác định (name-based, RFC 4122 v5 – SHA-1) từ một chuỗi tên.
/// Cùng đầu vào => cùng GUID trên mọi máy, mọi lần chạy (Flat Naming không cần cơ quan cấp phát tập trung).
/// Dùng làm EventId của OrderStatusChangedEvent: (OrderId, Version) => EventId, nhờ đó một sự kiện
/// được phát lại nhiều lần (retry / crash recovery) vẫn mang cùng một định danh => consumer khử trùng lặp được.
/// </summary>
public static class DeterministicGuid
{
    /// <summary>Namespace riêng của hệ thống (giá trị cố định, sinh ngẫu nhiên một lần).</summary>
    public static readonly Guid SystemNamespace = new("6f1c3c3e-2b8a-4c55-9a51-8f6f2b1d7e10");

    public static Guid Create(string name) => Create(SystemNamespace, name);

    public static Guid Create(Guid namespaceId, string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);

        Span<byte> namespaceBytes = stackalloc byte[16];
        namespaceId.TryWriteBytes(namespaceBytes, bigEndian: true, out _);

        var nameBytes = Encoding.UTF8.GetBytes(name);
        var buffer = new byte[16 + nameBytes.Length];
        namespaceBytes.CopyTo(buffer);
        nameBytes.CopyTo(buffer, 16);

        Span<byte> hash = stackalloc byte[20];
#pragma warning disable CA5350 // SHA-1 là yêu cầu của RFC 4122 v5, không dùng cho mục đích bảo mật
        SHA1.HashData(buffer, hash);
#pragma warning restore CA5350

        Span<byte> guidBytes = hash[..16];
        guidBytes[6] = (byte)((guidBytes[6] & 0x0F) | 0x50); // version 5
        guidBytes[8] = (byte)((guidBytes[8] & 0x3F) | 0x80); // RFC 4122 variant

        return new Guid(guidBytes, bigEndian: true);
    }
}
