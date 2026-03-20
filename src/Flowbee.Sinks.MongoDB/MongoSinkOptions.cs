namespace Flowbee.Sinks.MongoDB;

public sealed class MongoSinkOptions
{
    public string ConnectionString { get; set; } = "mongodb://localhost:27017";
    public string DatabaseName     { get; set; } = "flowbee";

    /// <summary>
    /// Collection name. Defaults to the entity type name (lowercase) if not set.
    /// </summary>
    public string? CollectionName { get; set; }

    /// <summary>
    /// Whether to use ordered bulk writes (fail-fast on first error)
    /// or unordered (continue on error).
    /// </summary>
    public bool OrderedWrites { get; set; } = false;
}
