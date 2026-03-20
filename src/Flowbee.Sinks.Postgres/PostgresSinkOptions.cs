namespace Flowbee.Sinks.Postgres;

public sealed class PostgresSinkOptions
{
    public string ConnectionString { get; set; } = "Host=localhost;Database=flowbee;Username=postgres";

    /// <summary>
    /// Target table name. Defaults to the entity type name (snake_case) if not set.
    /// </summary>
    public string? TableName { get; set; }

    /// <summary>
    /// Columns to include in the COPY. If empty, all public properties are used.
    /// Order must match the property mapping in ColumnMapper.
    /// </summary>
    public IReadOnlyList<string> Columns { get; set; } = Array.Empty<string>();
}
