namespace Flowbee.Core.Configuration;

public class BatchOptions
{
    /// <summary>Flush when the batch reaches this many messages.</summary>
    public int MaxSize { get; set; } = 100;

    /// <summary>Flush when a batch has been open this long, even if not full.</summary>
    public TimeSpan MaxAge { get; set; } = TimeSpan.FromSeconds(5);
}
