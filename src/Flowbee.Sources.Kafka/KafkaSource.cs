using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Flowbee.Core.Abstractions;
using Flowbee.Core.Models;
using Microsoft.Extensions.Logging;

namespace Flowbee.Sources.Kafka;

/// <summary>
/// IMessageSource implementation backed by a Confluent Kafka consumer.
/// The source owns deserialization — failures yield SourceError&lt;TMessage&gt;
/// rather than throwing, so the pipeline can route them to the DLQ.
/// </summary>
public sealed class KafkaSource<TMessage> : IMessageSource<TMessage>
{
    private readonly KafkaSourceOptions _opts;
    private readonly IFlowbeeDeserializer<TMessage> _deserializer;
    private readonly ILogger<KafkaSource<TMessage>> _logger;

    private IConsumer<string, byte[]>? _consumer;
    private IProducer<string, byte[]>? _dlqProducer; // lazy, only if DLQ topic configured

    // Local file offset store (used when OffsetTracking = LocalFile)
    private Dictionary<string, long>? _localOffsets;

    public KafkaSource(
        KafkaSourceOptions opts,
        IFlowbeeDeserializer<TMessage> deserializer,
        ILogger<KafkaSource<TMessage>> logger)
    {
        _opts         = opts;
        _deserializer = deserializer;
        _logger       = logger;
    }

    // ── IMessageSource ───────────────────────────────────────────────────────

    public async IAsyncEnumerable<SourceResult<TMessage>> ReadAsync(
        [EnumeratorCancellation] CancellationToken ct)
    {
        var consumer = EnsureConsumer();

        while (!ct.IsCancellationRequested)
        {
            // Consume one message (cannot yield inside catch, so capture results outside)
            ConsumeResult<string, byte[]>? result = null;
            Exception? consumeEx = null;
            bool fatalConsumeError = false;

            try
            {
                result = consumer.Consume(_opts.PollTimeout);
            }
            catch (OperationCanceledException)
            {
                yield break;
            }
            catch (KafkaException ex)
            {
                _logger.LogError(ex, "[KafkaSource] Fatal consumer error — stopping.");
                consumeEx        = ex;
                fatalConsumeError = true;
            }

            if (fatalConsumeError)
            {
                yield return new SourceError<TMessage>(consumeEx!, string.Empty, null, null);
                yield break;
            }

            if (result is null || result.IsPartitionEOF)
                continue;

            var headers = BuildHeaders(result.Message.Headers);
            var topic   = result.Topic;
            var key     = result.Message.Key;
            var raw     = result.Message.Value;

            TMessage msg = default!;
            Exception? deserEx = null;

            try
            {
                var ctx = new DeserializationContext(topic, key, headers);
                msg = _deserializer.Deserialize(raw, ctx);
            }
            catch (Exception ex)
            {
                deserEx = ex;
            }

            if (deserEx is not null)
            {
                yield return new SourceError<TMessage>(deserEx, topic, key, raw);
                continue;
            }

            var metadata = new KafkaMessageMetadata
            {
                Topic         = topic,
                Partition     = result.Partition.Value,
                Offset        = result.Offset.Value,
                ConsumeResult = result,
            };

            yield return new SuccessMessage<TMessage>(
                new IncomingMessage<TMessage>(msg, topic, key, headers, metadata));
        }
    }

    public Task AcknowledgeAsync(IncomingMessage<TMessage> message, CancellationToken ct)
    {
        if (_opts.OffsetTracking == KafkaOffsetTracking.Manual)
            return Task.CompletedTask;

        if (message.SourceMetadata is not KafkaMessageMetadata meta
            || meta.ConsumeResult is not ConsumeResult<string, byte[]> result)
            return Task.CompletedTask;

        switch (_opts.OffsetTracking)
        {
            case KafkaOffsetTracking.ConsumerGroup:
                _consumer?.StoreOffset(result);
                break;

            case KafkaOffsetTracking.LocalFile:
                StoreLocalOffset(result.Topic, result.Partition.Value, result.Offset.Value);
                break;

            case KafkaOffsetTracking.LocalDatabase:
                // SQLite offset storage is a stretch-goal; fall through for now
                _logger.LogWarning("[KafkaSource] LocalDatabase offset tracking is not yet implemented; treating as Manual.");
                break;
        }

        return Task.CompletedTask;
    }

    public Task NackAsync(IncomingMessage<TMessage> message, CancellationToken ct)
        => Task.CompletedTask; // Kafka has no per-message nack; handled by DLQ routing

    public async Task<bool> ForwardToDlqAsync(SourceError<TMessage> error, CancellationToken ct)
    {
        if (string.IsNullOrEmpty(_opts.DlqTopic) || error.RawData is null)
            return false;

        var producer = EnsureDlqProducer();
        var dlqMsg = new Message<string, byte[]>
        {
            Key   = error.Key ?? string.Empty,
            Value = error.RawData,
            Headers = new Headers
            {
                { "flowbee-dlq-reason",    Encoding.UTF8.GetBytes(error.Exception.Message) },
                { "flowbee-dlq-topic",     Encoding.UTF8.GetBytes(error.Topic ?? string.Empty) },
                { "flowbee-dlq-timestamp", Encoding.UTF8.GetBytes(DateTimeOffset.UtcNow.ToString("O")) },
            },
        };

        await producer.ProduceAsync(_opts.DlqTopic, dlqMsg, ct);
        return true;
    }

    // ── Private helpers ──────────────────────────────────────────────────────

    private IConsumer<string, byte[]> EnsureConsumer()
    {
        if (_consumer is not null)
            return _consumer;

        var config = new ConsumerConfig
        {
            BootstrapServers = _opts.BootstrapServers,
            GroupId          = _opts.GroupId,
            EnableAutoCommit = _opts.EnableAutoCommit,
            AutoOffsetReset  = AutoOffsetReset.Earliest,
        };

        // Apply local file offsets if needed
        if (_opts.OffsetTracking == KafkaOffsetTracking.LocalFile)
            _localOffsets = LoadLocalOffsets();

        foreach (var kv in _opts.AdditionalConfig)
            config.Set(kv.Key, kv.Value);

        _consumer = new ConsumerBuilder<string, byte[]>(config).Build();
        _consumer.Subscribe(_opts.Topics);
        return _consumer;
    }

    private IProducer<string, byte[]> EnsureDlqProducer()
    {
        if (_dlqProducer is not null)
            return _dlqProducer;

        var config = new ProducerConfig { BootstrapServers = _opts.BootstrapServers };
        _dlqProducer = new ProducerBuilder<string, byte[]>(config).Build();
        return _dlqProducer;
    }

    private static IReadOnlyDictionary<string, string> BuildHeaders(Headers? headers)
    {
        if (headers is null || headers.Count == 0)
            return new Dictionary<string, string>();

        var dict = new Dictionary<string, string>(headers.Count);
        foreach (var h in headers)
            dict[h.Key] = Encoding.UTF8.GetString(h.GetValueBytes());
        return dict;
    }

    // ── Local file offsets ────────────────────────────────────────────────────

    private Dictionary<string, long> LoadLocalOffsets()
    {
        if (!File.Exists(_opts.LocalOffsetFilePath))
            return new();

        try
        {
            var json = File.ReadAllText(_opts.LocalOffsetFilePath);
            return JsonSerializer.Deserialize<Dictionary<string, long>>(json) ?? new();
        }
        catch
        {
            return new();
        }
    }

    private void StoreLocalOffset(string topic, int partition, long offset)
    {
        _localOffsets ??= new();
        var key = $"{topic}:{partition}";
        _localOffsets[key] = offset + 1; // store next-to-fetch offset
        File.WriteAllText(
            _opts.LocalOffsetFilePath,
            JsonSerializer.Serialize(_localOffsets));
    }

    // ── IAsyncDisposable ─────────────────────────────────────────────────────

    public ValueTask DisposeAsync()
    {
        _consumer?.Close();
        _consumer?.Dispose();
        _dlqProducer?.Flush(TimeSpan.FromSeconds(5));
        _dlqProducer?.Dispose();
        return ValueTask.CompletedTask;
    }
}
