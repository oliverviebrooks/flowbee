using Flowbee.Core.Enums;
using Flowbee.Core.Extensions;
using Flowbee.Sample.KafkaToMongo;
using Flowbee.Serialization.Protobuf;
using Flowbee.Sinks.Console;
using Flowbee.Sinks.MongoDB;
using Flowbee.Sources.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((ctx, services) =>
    {
        services
            .AddFlowbee<OrderProto, OrderDocument>("orders")

            // ── Source: Kafka ───────────────────────────────────────────────
            .UseKafkaSource(k => k
                .BootstrapServers(ctx.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092")
                .Topics("orders")
                .GroupId("flowbee-orders")
                .OffsetTracking(KafkaOffsetTracking.ConsumerGroup)
                .UseDeserializer(new ProtobufDeserializer<OrderProto>()))

            // ── Mapper: proto → document ─────────────────────────────────────
            .UseMapper((proto, mapCtx) => new OrderDocument
            {
                OrderId    = proto.OrderId,
                CustomerId = proto.CustomerId,
                TotalUsd   = proto.TotalUsd,
                Status     = proto.Status,
                CreatedAt  = DateTimeOffset.FromUnixTimeMilliseconds(proto.CreatedUtc),
                IngestedAt = mapCtx.ReceivedAt,
                KafkaTopic = mapCtx.Topic,
            })

            // ── Batch: 500 messages or 10 seconds, whichever comes first ─────
            .ConfigureBatch(b =>
            {
                b.MaxSize = 500;
                b.MaxAge  = TimeSpan.FromSeconds(10);
            })

            // ── Commit: after the batch is confirmed written ──────────────────
            .UseCommitStrategy(CommitStrategy.AfterBatchWritten)

            // ── DLQ: retry sink up to 5 times, then alert and skip ───────────
            .ConfigureDlq(d => d
                .OnDeserializationFailure(DlqAction.LogAndSkip)
                .OnMappingFailure(DlqAction.LogAndSkip)
                .OnSinkFailure(DlqAction.RetryThenAlert)
                .MaxRetries(5)
                .RetryDelay(TimeSpan.FromSeconds(2))
                .AlertChannels(AlertChannel.Log))

            // ── Sinks: MongoDB + console for observability ────────────────────
            .ConfigureSinks(s => s
                .AddMongoSink<OrderDocument>(m =>
                {
                    m.ConnectionString = ctx.Configuration["Mongo:ConnectionString"]
                                         ?? "mongodb://localhost:27017";
                    m.DatabaseName     = "orders_db";
                    m.CollectionName   = "orders";
                })
                .AddConsoleSink<OrderDocument>(c =>
                {
                    c.Format     = Flowbee.Core.Enums.ConsoleOutputFormat.PrettyJson;
                    c.LinePrefix = "[order] ";
                }))

            .Register();
    })
    .Build();

await host.RunAsync();
