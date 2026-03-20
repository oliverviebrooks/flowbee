namespace Flowbee.Sinks.EfCore;

public sealed class EfCoreSinkOptions
{
    /// <summary>
    /// Whether to call SaveChangesAsync once per batch (true, default)
    /// or once per entity (false, slower but immediately visible).
    /// </summary>
    public bool BatchSave { get; set; } = true;
}
