using System.Reflection;
using System.Text.RegularExpressions;
using Flowbee.Core.Abstractions;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Flowbee.Sinks.Postgres;

/// <summary>
/// Uses Npgsql's binary COPY to bulk-insert rows into a Postgres table.
/// The column set is derived from the entity's public read/write properties,
/// or overridden via PostgresSinkOptions.Columns.
/// </summary>
public sealed class NpgsqlBulkSink<TEntity> : IEntitySink<TEntity>
{
    private readonly PostgresSinkOptions _opts;
    private readonly ILogger<NpgsqlBulkSink<TEntity>> _logger;
    private readonly string _tableName;
    private readonly PropertyInfo[] _props;
    private readonly string _copyCommand;

    public NpgsqlBulkSink(PostgresSinkOptions opts, ILogger<NpgsqlBulkSink<TEntity>> logger)
    {
        _opts   = opts;
        _logger = logger;

        _tableName = opts.TableName ?? ToSnakeCase(typeof(TEntity).Name);

        // Resolve the ordered set of properties matching the column list
        var allProps = typeof(TEntity)
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(p => p.CanRead)
            .ToArray();

        if (opts.Columns.Count > 0)
        {
            _props = opts.Columns
                .Select(col => allProps.First(p =>
                    string.Equals(p.Name, col, StringComparison.OrdinalIgnoreCase)
                    || string.Equals(ToSnakeCase(p.Name), col, StringComparison.OrdinalIgnoreCase)))
                .ToArray();
        }
        else
        {
            _props = allProps;
        }

        var cols = string.Join(", ", _props.Select(p => ToSnakeCase(p.Name)));
        _copyCommand = $"COPY {_tableName} ({cols}) FROM STDIN (FORMAT BINARY)";
    }

    public async Task WriteAsync(IReadOnlyList<TEntity> batch, CancellationToken ct)
    {
        if (batch.Count == 0) return;

        await using var conn = new NpgsqlConnection(_opts.ConnectionString);
        await conn.OpenAsync(ct);

        await using var writer = await conn.BeginBinaryImportAsync(_copyCommand, ct);

        foreach (var entity in batch)
        {
            await writer.StartRowAsync(ct);
            foreach (var prop in _props)
            {
                var value = prop.GetValue(entity);
                if (value is null)
                    await writer.WriteNullAsync(ct);
                else
                    await writer.WriteAsync(value, ct);
            }
        }

        await writer.CompleteAsync(ct);

        _logger.LogDebug(
            "[NpgsqlBulkSink] Copied {Count} rows into {Table}.",
            batch.Count, _tableName);
    }

    private static string ToSnakeCase(string name)
        => Regex.Replace(name, "(?<=[a-z0-9])(?=[A-Z])", "_").ToLowerInvariant();
}
