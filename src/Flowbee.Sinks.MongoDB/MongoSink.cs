using Flowbee.Core.Abstractions;
using Microsoft.Extensions.Logging;
using MongoDB.Driver;

namespace Flowbee.Sinks.MongoDB;

public sealed class MongoSink<TEntity> : IEntitySink<TEntity>
{
    private readonly IMongoCollection<TEntity> _collection;
    private readonly MongoSinkOptions _opts;
    private readonly ILogger<MongoSink<TEntity>> _logger;

    public MongoSink(MongoSinkOptions opts, ILogger<MongoSink<TEntity>> logger)
    {
        _opts   = opts;
        _logger = logger;

        var client = new MongoClient(opts.ConnectionString);
        var db     = client.GetDatabase(opts.DatabaseName);
        var name   = opts.CollectionName ?? typeof(TEntity).Name.ToLowerInvariant();
        _collection = db.GetCollection<TEntity>(name);
    }

    public async Task WriteAsync(IReadOnlyList<TEntity> batch, CancellationToken ct)
    {
        if (batch.Count == 0) return;

        var writeModels = batch
            .Select(e => new InsertOneModel<TEntity>(e))
            .Cast<WriteModel<TEntity>>()
            .ToList();

        var bulkOptions = new BulkWriteOptions { IsOrdered = _opts.OrderedWrites };
        await _collection.BulkWriteAsync(writeModels, bulkOptions, ct);

        _logger.LogDebug(
            "[MongoSink] Inserted {Count} documents into {Collection}.",
            batch.Count, _collection.CollectionNamespace.CollectionName);
    }
}
