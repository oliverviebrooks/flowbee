using System.Diagnostics;
using Flowbee.Core.Abstractions;
using Flowbee.Core.Configuration;
using Flowbee.Core.Enums;
using Flowbee.Core.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Flowbee.Core.Pipeline;

/// <summary>
/// The core pipeline engine. Reads from the source, maps messages to entities,
/// batches them, writes to the sink, and commits — routing failures through
/// the DLQ handler at each stage.
/// </summary>
public sealed class FlowbeePipeline<TMessage, TEntity> : BackgroundService
{
    private readonly IMessageSource<TMessage> _source;
    private readonly IMessageMapper<TMessage, TEntity> _mapper;
    private readonly IEntitySink<TEntity> _sink;
    private readonly IDlqHandler _dlq;
    private readonly FlowbeeOptions _options;
    private readonly ILogger<FlowbeePipeline<TMessage, TEntity>> _logger;

    public FlowbeePipeline(
        IMessageSource<TMessage> source,
        IMessageMapper<TMessage, TEntity> mapper,
        IEntitySink<TEntity> sink,
        IDlqHandler dlq,
        FlowbeeOptions options,
        ILogger<FlowbeePipeline<TMessage, TEntity>> logger)
    {
        _source = source;
        _mapper = mapper;
        _sink   = sink;
        _dlq    = dlq;
        _options = options;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        _logger.LogInformation(
            "[Flowbee:{Pipeline}] Starting — batch.size={Size} batch.age={Age} commit={Commit}",
            _options.PipelineName,
            _options.Batch.MaxSize,
            _options.Batch.MaxAge,
            _options.CommitStrategy);

        // Pre-commit: ack immediately after receiving the full batch
        if (_options.CommitStrategy == CommitStrategy.AfterBatchReceived)
            _logger.LogWarning(
                "[Flowbee:{Pipeline}] CommitStrategy=AfterBatchReceived — messages may be lost if the sink fails.",
                _options.PipelineName);

        var batch = new List<(IncomingMessage<TMessage> Source, TEntity Entity)>(
            _options.Batch.MaxSize);
        var timer = Stopwatch.StartNew();

        await foreach (var result in _source.ReadAsync(ct))
        {
            switch (result)
            {
                case SourceError<TMessage> err:
                    var errDecision = await _dlq.HandleAsync(new DlqContext(
                        DlqStage.Deserialization,
                        err.Exception,
                        err.Topic,
                        AttemptNumber: 1,
                        RawData: err.RawData), ct);

                    if (result is SourceError<TMessage> srcErr
                        && _options.Dlq.ActionFor(DlqStage.Deserialization) == DlqAction.ForwardToDlq)
                        await _source.ForwardToDlqAsync(srcErr, ct);

                    if (errDecision == DlqDecision.Stop) return;
                    continue;

                case SuccessMessage<TMessage> ok:
                    TEntity entity;
                    try
                    {
                        var ctx = new MappingContext(
                            ok.Message.Topic,
                            ok.Message.Key,
                            DateTimeOffset.UtcNow);
                        entity = _mapper.Map(ok.Message.Payload, ctx);
                    }
                    catch (Exception ex)
                    {
                        var mapDecision = await _dlq.HandleAsync(new DlqContext(
                            DlqStage.Mapping, ex, ok.Message.Topic,
                            AttemptNumber: 1,
                            DeserializedMessage: ok.Message.Payload), ct);

                        if (mapDecision == DlqDecision.Stop) return;
                        continue;
                    }

                    batch.Add((ok.Message, entity));

                    if (_options.CommitStrategy == CommitStrategy.AfterBatchReceived)
                        await _source.AcknowledgeAsync(ok.Message, ct);

                    break;
            }

            bool shouldFlush = batch.Count >= _options.Batch.MaxSize
                            || timer.Elapsed >= _options.Batch.MaxAge;

            if (shouldFlush && batch.Count > 0)
            {
                bool stop = await FlushAsync(batch, ct);
                batch.Clear();
                timer.Restart();
                if (stop) return;
            }
        }

        // Drain remaining messages on clean shutdown
        if (batch.Count > 0)
            await FlushAsync(batch, ct);

        _logger.LogInformation("[Flowbee:{Pipeline}] Stopped.", _options.PipelineName);
    }

    /// <summary>Write the batch to the sink with retry logic. Returns true if the pipeline should stop.</summary>
    private async Task<bool> FlushAsync(
        List<(IncomingMessage<TMessage> Source, TEntity Entity)> batch,
        CancellationToken ct)
    {
        var entities = batch.Select(b => b.Entity).ToList();
        int attempt = 0;

        while (true)
        {
            attempt++;
            try
            {
                await _sink.WriteAsync(entities, ct);

                _logger.LogDebug(
                    "[Flowbee:{Pipeline}] Flushed {Count} entities to sink.",
                    _options.PipelineName, entities.Count);

                if (_options.CommitStrategy == CommitStrategy.AfterBatchWritten)
                    foreach (var item in batch)
                        await _source.AcknowledgeAsync(item.Source, ct);

                return false;
            }
            catch (Exception ex)
            {
                var decision = await _dlq.HandleAsync(new DlqContext(
                    DlqStage.Sink, ex,
                    batch[0].Source.Topic,
                    attempt,
                    MappedEntity: entities), ct);

                if (decision == DlqDecision.Retry
                    && attempt < _options.Dlq.MaxRetries)
                {
                    await Task.Delay(_options.Dlq.RetryDelay, ct);
                    continue;
                }

                if (decision == DlqDecision.Stop)
                    return true;

                // Skip — drop the batch and continue
                return false;
            }
        }
    }

    public override void Dispose()
    {
        // Synchronously drain the source (best effort on shutdown)
        _source.DisposeAsync().AsTask().GetAwaiter().GetResult();
        base.Dispose();
    }
}
