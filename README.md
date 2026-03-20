# Flowbee

A modular .NET 8 library for streaming messages from a source (Kafka, and extensible to RabbitMQ, MQTT, etc.) into one or more typed sinks (MongoDB, EF Core, Postgres, email, console) with configurable batching, dead-letter queue handling, and alert routing.

Flowbee is structured as a set of NuGet-ready packages so you only take the dependencies you need.

---

## Packages

| Package | Purpose |
|---|---|
| `Flowbee.Core` | Abstractions, pipeline engine, DLQ handler, builder DSL |
| `Flowbee.Sources.Kafka` | Confluent Kafka consumer source |
| `Flowbee.Serialization.Protobuf` | Google.Protobuf deserializer |
| `Flowbee.Sinks.Console` | Writes JSON to stdout |
| `Flowbee.Sinks.MongoDB` | Bulk-insert via MongoDB.Driver |
| `Flowbee.Sinks.EfCore` | `DbContext.AddRangeAsync` via EF Core |
| `Flowbee.Sinks.Postgres` | High-throughput binary COPY via Npgsql |
| `Flowbee.Sinks.Email` | SMTP delivery, per-entity or per-batch |

---

## Quick start

```csharp
// Program.cs (or any IHostBuilder ConfigureServices call)
using Flowbee.Core.Enums;
using Flowbee.Core.Extensions;
using Flowbee.Serialization.Protobuf;
using Flowbee.Sinks.Console;
using Flowbee.Sinks.MongoDB;
using Flowbee.Sources.Kafka;

services
    .AddFlowbee<OrderProto, OrderDocument>("orders")

    .UseKafkaSource(k => k
        .BootstrapServers("broker:9092")
        .Topics("orders")
        .GroupId("flowbee-orders"))

    .UseProtobufDeserializer()

    .UseMapper((proto, ctx) => new OrderDocument
    {
        OrderId    = proto.OrderId,
        IngestedAt = ctx.ReceivedAt,
        KafkaTopic = ctx.Topic,
    })

    .ConfigureBatch(b =>
    {
        b.MaxSize = 500;
        b.MaxAge  = TimeSpan.FromSeconds(10);
    })

    .UseCommitStrategy(CommitStrategy.AfterBatchWritten)

    .ConfigureDlq(d => d
        .OnSinkFailure(DlqAction.RetryThenAlert)
        .MaxRetries(5)
        .RetryDelay(TimeSpan.FromSeconds(2)))

    .ConfigureSinks(s => s
        .AddMongoSink<OrderDocument>(m =>
        {
            m.ConnectionString = "mongodb://localhost:27017";
            m.DatabaseName     = "orders_db";
            m.CollectionName   = "orders";
        })
        .AddConsoleSink<OrderDocument>())

    .Register();
```

`Register()` adds `FlowbeePipeline<TMessage, TEntity>` as an `IHostedService`. It starts automatically when `Host.RunAsync()` is called and stops gracefully on shutdown.

---

## Architecture

```
IMessageSource<TMessage>
        │
        │  yields SourceResult<TMessage>
        │  (SuccessMessage | SourceError)
        ▼
  FlowbeePipeline
        │
        ├── SourceError ──► IDlqHandler ──► Skip / Retry / Stop / ForwardToDlq
        │
        ├── IMessageMapper<TMessage, TEntity>
        │       mapping failure ──► IDlqHandler
        │
        ├── batch accumulator (MaxSize OR MaxAge)
        │
        └── IEntitySink<TEntity>.WriteAsync(batch)
                sink failure ──► IDlqHandler (with retry loop)
                success ──► IMessageSource.AcknowledgeAsync (per CommitStrategy)
```

The pipeline is a `BackgroundService`. The source owns deserialization — errors yield `SourceError<TMessage>` so failures are routed through the DLQ without try/catch around an `IAsyncEnumerable`.

---

## Builder reference

### Entry point

```csharp
services.AddFlowbee<TMessage, TEntity>(string pipelineName)
```

Returns a `FlowbeeBuilder<TMessage, TEntity>`. All methods return the builder for chaining. Call `.Register()` last.

---

### Source

```csharp
// Register a type resolved from DI
.UseSource<MySource>()

// Register a factory
.UseSource(sp => new MySource(sp.GetRequiredService<MyDep>()))

// Register an instance
.UseSource(mySourceInstance)
```

#### Kafka source

```csharp
.UseKafkaSource(k => k
    .BootstrapServers("broker1:9092,broker2:9092")
    .Topics("topic-a", "topic-b")
    .GroupId("my-consumer-group")
    .OffsetTracking(KafkaOffsetTracking.ConsumerGroup)   // default
    .PollTimeout(TimeSpan.FromMilliseconds(200))         // default
    .DlqTopic("my-topic-dlq")                           // optional
    .UseDeserializer<MyDeserializer>()
    .UseDeserializer(myDeserializerInstance))
```

**Offset tracking modes**

| Value | Behaviour |
|---|---|
| `ConsumerGroup` | Kafka broker tracks offsets via consumer group (default) |
| `LocalFile` | JSON file at `LocalOffsetFilePath`; survives broker resets |
| `LocalDatabase` | SQLite (planned; currently falls back to Manual) |
| `Manual` | Application controls all offset storage; `AcknowledgeAsync` is a no-op |

**Additional Confluent config**

Any Confluent `ConsumerConfig` key/value can be passed through:

```csharp
.UseKafkaSource(k => k
    ...
    // via KafkaSourceOptions directly if needed:
    // opts.AdditionalConfig["socket.keepalive.enable"] = "true"
)
```

---

### Protobuf deserializer

```csharp
.UseProtobufDeserializer()   // TMessage must implement IMessage<TMessage>
```

For non-Protobuf messages, implement `IFlowbeeDeserializer<TMessage>`:

```csharp
public class JsonDeserializer<T> : IFlowbeeDeserializer<T>
{
    public T Deserialize(ReadOnlySpan<byte> data, DeserializationContext ctx)
        => JsonSerializer.Deserialize<T>(data)!;
}
```

---

### Mapper

```csharp
// Lambda (no separate class needed)
.UseMapper((msg, ctx) => new MyEntity
{
    Id        = msg.Id,
    Topic     = ctx.Topic,
    ReceivedAt = ctx.ReceivedAt,
})

// Or implement IMessageMapper<TMessage, TEntity>
.UseMapper<MyMapper>()
```

`MappingContext` fields:

| Field | Type | Description |
|---|---|---|
| `Topic` | `string` | Source topic/queue name |
| `Key` | `string?` | Message key |
| `ReceivedAt` | `DateTimeOffset` | UTC timestamp when the message was received |

---

### Batching

```csharp
.ConfigureBatch(b =>
{
    b.MaxSize = 100;                        // default: 100
    b.MaxAge  = TimeSpan.FromSeconds(5);    // default: 5s
})
```

A batch is flushed when either threshold is reached first. The pipeline checks after each received message.

---

### Commit strategy

```csharp
.UseCommitStrategy(CommitStrategy.AfterBatchWritten)  // default — safest
```

| Value | When offsets are committed |
|---|---|
| `AfterBatchWritten` | After `IEntitySink.WriteAsync` succeeds (default) |
| `AfterBatchReceived` | Immediately after all messages in a batch are received — fast but risks loss if sink fails |
| `Manual` | Never; the application calls `IMessageSource.AcknowledgeAsync` itself |

---

### DLQ configuration

```csharp
.ConfigureDlq(d => d
    .DefaultAction(DlqAction.LogAndSkip)           // default for all stages
    .OnDeserializationFailure(DlqAction.LogAndSkip)
    .OnMappingFailure(DlqAction.LogAndSkip)
    .OnSinkFailure(DlqAction.RetryThenAlert)
    .MaxRetries(3)                                 // default: 3
    .RetryDelay(TimeSpan.FromSeconds(1))           // default: 1s
    .AlertChannels(AlertChannel.Log | AlertChannel.Email)
    .DlqDestination("my-topic-dlq")
    .AddAlertSender<MyEmailAlertSender>()          // custom sender
    .AddAlertSender(myAlertSenderInstance))
```

**DLQ actions**

| `DlqAction` | Behaviour |
|---|---|
| `LogAndSkip` | Log the error, drop the message, continue (default) |
| `LogAndAlert` | Log + fire `IAlertSender` at Warning severity, then skip |
| `RetryThenSkip` | Retry up to `MaxRetries` times, then skip |
| `RetryThenAlert` | Retry up to `MaxRetries` times, then alert + skip |
| `StopAndAlert` | Fire `IAlertSender` at Critical severity, stop the pipeline |
| `StopAndThrow` | Stop the pipeline without alerting |
| `ForwardToDlq` | Re-publish the raw bytes to `DlqDestination` via the source, then skip |

**Alert channels** (`[Flags]` enum)

| `AlertChannel` | Trigger |
|---|---|
| `None` | Alerts suppressed |
| `Log` | Built-in `LogAlertSender` (always active) |
| `Email` | Requires a registered `IAlertSender` that handles email |
| `Slack` | Requires a registered `IAlertSender` that handles Slack |
| `Webhook` | Requires a registered `IAlertSender` that handles webhooks |

Custom alert sender:

```csharp
public class SlackAlertSender : IAlertSender
{
    public async Task SendAsync(FlowbeeAlert alert, CancellationToken ct)
    {
        // post alert.Message to Slack
    }
}

// register it:
.ConfigureDlq(d => d.AddAlertSender<SlackAlertSender>())
```

---

### Sinks

```csharp
.ConfigureSinks(s => s
    .AddMongoSink<TEntity>(m => { ... })
    .AddConsoleSink<TEntity>()
    .AddEfCoreSink<TEntity, MyDbContext>()
    .AddPostgresSink<TEntity>(p => { ... })
    .AddEmailSink<TEntity>(e => { ... }))
```

When more than one sink is registered, Flowbee automatically wraps them in a `CompositeSink` that calls all sinks in parallel via `Task.WhenAll`. If any sink throws, the exception propagates to the DLQ retry loop.

#### Console sink

```csharp
.AddConsoleSink<TEntity>(c =>
{
    c.Format     = ConsoleOutputFormat.PrettyJson;  // or Json (compact)
    c.LinePrefix = "[order] ";                       // optional
})
```

#### MongoDB sink

```csharp
.AddMongoSink<TEntity>(m =>
{
    m.ConnectionString = "mongodb://localhost:27017";
    m.DatabaseName     = "mydb";
    m.CollectionName   = "orders";      // defaults to typeof(TEntity).Name.ToLower()
    m.OrderedWrites    = false;         // default: unordered bulk insert
})
```

#### EF Core sink

```csharp
// Register the DbContextFactory separately (Flowbee does not do this for you):
services.AddDbContextFactory<MyDbContext>(opts =>
    opts.UseSqlServer(connectionString));

// Then add the sink:
.AddEfCoreSink<TEntity, MyDbContext>(o =>
{
    o.BatchSave = true;  // default: single SaveChangesAsync per batch
})
```

#### Postgres sink (binary COPY)

```csharp
.AddPostgresSink<TEntity>(p =>
{
    p.ConnectionString = "Host=localhost;Database=mydb;Username=app";
    p.TableName        = "orders";   // defaults to snake_case of entity type name
    p.Columns          = new[] { "order_id", "customer_id", "total_usd" };
    // Columns order must match public property declaration order if omitted
})
```

Uses Npgsql's binary `COPY … FROM STDIN` for maximum throughput. Property names are automatically converted to `snake_case` for column matching.

#### Email sink

```csharp
.AddEmailSink<TEntity>(e =>
{
    e.SmtpHost        = "smtp.example.com";
    e.SmtpPort        = 587;
    e.UseSsl          = true;
    e.Username        = "alerts@example.com";
    e.Password        = Environment.GetEnvironmentVariable("SMTP_PASSWORD")!;
    e.FromAddress     = "alerts@example.com";
    e.FromName        = "Flowbee";
    e.ToAddresses     = new[] { "oncall@example.com" };
    e.Aggregation     = AggregationMode.PerBatch;   // or PerEntity
    e.SubjectTemplate = "[Flowbee:{PipelineName}] {Count} new item(s)";
    e.PipelineName    = "orders";
})
```

---

## Custom source

Implement `IMessageSource<TMessage>`:

```csharp
public class RabbitMqSource<TMessage> : IMessageSource<TMessage>
{
    public async IAsyncEnumerable<SourceResult<TMessage>> ReadAsync(
        [EnumeratorCancellation] CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var (raw, routingKey) = await _channel.DequeueAsync(ct);

            TMessage msg;
            try
            {
                msg = _deserializer.Deserialize(raw, new DeserializationContext(routingKey, null, ...));
            }
            catch (Exception ex)
            {
                yield return new SourceError<TMessage>(ex, routingKey, null, raw);
                continue;
            }

            yield return new SuccessMessage<TMessage>(
                new IncomingMessage<TMessage>(msg, routingKey, null, headers, metadata));
        }
    }

    public Task AcknowledgeAsync(IncomingMessage<TMessage> msg, CancellationToken ct)
    {
        // ack the delivery tag
        return Task.CompletedTask;
    }

    public Task NackAsync(IncomingMessage<TMessage> msg, CancellationToken ct)
    {
        // nack / requeue
        return Task.CompletedTask;
    }

    public ValueTask DisposeAsync() { /* close channel */ return ValueTask.CompletedTask; }
}
```

Register it with:

```csharp
.UseSource<RabbitMqSource<OrderProto>>()
// or
.UseSource(sp => new RabbitMqSource<OrderProto>(sp.GetRequiredService<IConnection>(), ...))
```

---

## Custom sink

Implement `IEntitySink<TEntity>`:

```csharp
public class ElasticsearchSink<TEntity> : IEntitySink<TEntity>
{
    public async Task WriteAsync(IReadOnlyList<TEntity> batch, CancellationToken ct)
    {
        var response = await _client.BulkAsync(b => b.IndexMany(batch), ct);
        if (response.Errors)
            throw new Exception("Elasticsearch bulk index error");
    }
}
```

Register it with:

```csharp
.ConfigureSinks(s => s.AddSink<ElasticsearchSink<OrderDocument>>())
// or
.ConfigureSinks(s => s.AddSink(sp => new ElasticsearchSink<OrderDocument>(...)))
```

---

## Key interfaces

| Interface | Package | Description |
|---|---|---|
| `IMessageSource<TMessage>` | Core | Yields `SourceResult<TMessage>` from a broker |
| `IFlowbeeDeserializer<T>` | Core | Converts raw bytes to `TMessage` |
| `IMessageMapper<TMessage, TEntity>` | Core | Converts `TMessage` to the sink's entity shape |
| `IEntitySink<TEntity>` | Core | Writes a typed batch to a destination |
| `IDlqHandler` | Core | Translates failures into Skip/Retry/Stop decisions |
| `IAlertSender` | Core | Delivers a `FlowbeeAlert` to an alert channel |

---

## Models

### `IncomingMessage<TMessage>`

| Property | Type | Description |
|---|---|---|
| `Payload` | `TMessage` | The deserialized message |
| `Topic` | `string` | Source topic or queue |
| `Key` | `string?` | Message key |
| `Headers` | `IReadOnlyDictionary<string, string>` | Message headers |
| `SourceMetadata` | `object` | Source-specific metadata (e.g. `KafkaMessageMetadata`) |

### `KafkaMessageMetadata`

| Property | Type | Description |
|---|---|---|
| `Topic` | `string` | Kafka topic |
| `Partition` | `int` | Partition number |
| `Offset` | `long` | Message offset |

### `DlqContext`

Passed to `IDlqHandler.HandleAsync` on every failure:

| Property | Type | Description |
|---|---|---|
| `Stage` | `DlqStage` | `Deserialization`, `Mapping`, or `Sink` |
| `Exception` | `Exception` | The exception that triggered the failure |
| `Topic` | `string` | Source topic |
| `AttemptNumber` | `int` | 1-based attempt count (>1 on retries) |
| `RawData` | `byte[]?` | Raw bytes (deserialization failures only) |
| `DeserializedMessage` | `object?` | Deserialized message (mapping failures only) |
| `MappedEntity` | `object?` | Mapped entities (sink failures only) |

### `FlowbeeAlert`

Delivered to `IAlertSender`:

| Property | Type | Description |
|---|---|---|
| `Severity` | `AlertSeverity` | `Info`, `Warning`, or `Critical` |
| `PipelineName` | `string` | Pipeline that fired the alert |
| `Stage` | `DlqStage` | Failure stage |
| `Message` | `string` | Human-readable description |
| `Exception` | `Exception?` | The underlying exception |
| `OccurredAt` | `DateTimeOffset` | UTC timestamp |

---

## Project structure

```
flowbee/
├── src/
│   ├── Flowbee.Core/
│   │   ├── Abstractions/        # Core interfaces
│   │   ├── Builder/             # FlowbeeBuilder, DlqBuilder, SinkBuilder, LambdaMapper
│   │   ├── Configuration/       # FlowbeeOptions, BatchOptions, DlqOptions
│   │   ├── Enums/               # DlqAction, AlertChannel, CommitStrategy, …
│   │   ├── Extensions/          # ServiceCollectionExtensions
│   │   ├── Models/              # IncomingMessage, SourceResult, DlqContext, …
│   │   └── Pipeline/            # FlowbeePipeline, DefaultDlqHandler, CompositeSink, …
│   ├── Flowbee.Sources.Kafka/
│   ├── Flowbee.Serialization.Protobuf/
│   ├── Flowbee.Sinks.Console/
│   ├── Flowbee.Sinks.MongoDB/
│   ├── Flowbee.Sinks.EfCore/
│   ├── Flowbee.Sinks.Postgres/
│   └── Flowbee.Sinks.Email/
├── samples/
│   └── Flowbee.Sample.KafkaToMongo/   # Full working example
└── tests/
    └── Flowbee.Core.Tests/            # xUnit tests for pipeline, DLQ, composite sink
```

---

## Running the sample

The sample streams `OrderProto` messages from a Kafka topic into MongoDB and the console.

```bash
# Start Kafka and MongoDB
docker run -d -p 9092:9092 --name kafka apache/kafka:3.7.0
docker run -d -p 27017:27017 --name mongo mongo:7

# Run
cd samples/Flowbee.Sample.KafkaToMongo
dotnet run
```

The sample reads from a Kafka `orders` topic using a `flowbee-orders` consumer group. Override the broker and connection string via environment variables or `appsettings.json` entries `Kafka:BootstrapServers` and `Mongo:ConnectionString`.

---

## Running the tests

```bash
dotnet test tests/Flowbee.Core.Tests
```

All 12 tests run without any infrastructure (mocked source/sink/DLQ).
