using Xunit;
using System.Runtime.CompilerServices;
using Flowbee.Core.Builder;
using Flowbee.Core.Abstractions;
using Flowbee.Core.Configuration;
using Flowbee.Core.Enums;
using Flowbee.Core.Models;
using Flowbee.Core.Pipeline;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Flowbee.Core.Tests;

public class FlowbeePipelineTests
{
    // ── Helpers ───────────────────────────────────────────────────────────────

    private static FlowbeePipeline<string, string> BuildPipeline(
        IMessageSource<string> source,
        IEntitySink<string>    sink,
        IDlqHandler?           dlq     = null,
        FlowbeeOptions?        options = null)
    {
        var opts = options ?? new FlowbeeOptions
        {
            PipelineName   = "test",
            CommitStrategy = CommitStrategy.AfterBatchWritten,
        };
        opts.Batch.MaxSize = 10;
        opts.Batch.MaxAge  = TimeSpan.FromSeconds(30);

        return new FlowbeePipeline<string, string>(
            source,
            new LambdaMapper<string, string>((msg, _) => msg.ToUpperInvariant()),
            sink,
            dlq ?? Mock.Of<IDlqHandler>(),
            opts,
            NullLogger<FlowbeePipeline<string, string>>.Instance);
    }

    private static IMessageSource<string> SourceFrom(params string[] messages)
    {
        var mock = new Mock<IMessageSource<string>>();
        mock.Setup(s => s.ReadAsync(It.IsAny<CancellationToken>()))
            .Returns(Yield(messages));
        mock.Setup(s => s.AcknowledgeAsync(
                It.IsAny<IncomingMessage<string>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        return mock.Object;

        static async IAsyncEnumerable<SourceResult<string>> Yield(
            string[] items,
            [EnumeratorCancellation] CancellationToken ct = default)
        {
            foreach (var item in items)
            {
                yield return new SuccessMessage<string>(
                    new IncomingMessage<string>(
                        item, "test-topic", null,
                        new Dictionary<string, string>(),
                        new object()));
            }
        }
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    [Fact]
    public async Task Pipeline_MapsAndWritesMessages()
    {
        var written = new List<IReadOnlyList<string>>();
        var sink    = new Mock<IEntitySink<string>>();
        sink.Setup(s => s.WriteAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<CancellationToken>()))
            .Callback<IReadOnlyList<string>, CancellationToken>((b, _) => written.Add(b))
            .Returns(Task.CompletedTask);

        var source   = SourceFrom("hello", "world");
        var pipeline = BuildPipeline(source, sink.Object);

        using var cts = new CancellationTokenSource();
        await pipeline.StartAsync(cts.Token);
        await Task.Delay(100);
        await pipeline.StopAsync(CancellationToken.None);

        Assert.NotEmpty(written);
        var flat = written.SelectMany(b => b).ToList();
        Assert.Contains("HELLO", flat);
        Assert.Contains("WORLD", flat);
    }

    [Fact]
    public async Task Pipeline_RoutesDeserializationErrorToDlq()
    {
        var dlq = new Mock<IDlqHandler>();
        dlq.Setup(d => d.HandleAsync(It.IsAny<DlqContext>(), It.IsAny<CancellationToken>()))
           .ReturnsAsync(DlqDecision.Skip);

        var sourceMock = new Mock<IMessageSource<string>>();
        sourceMock.Setup(s => s.ReadAsync(It.IsAny<CancellationToken>()))
                  .Returns(YieldError());
        sourceMock.Setup(s => s.AcknowledgeAsync(
                It.IsAny<IncomingMessage<string>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var sink     = Mock.Of<IEntitySink<string>>();
        var pipeline = BuildPipeline(sourceMock.Object, sink, dlq.Object);

        using var cts = new CancellationTokenSource();
        await pipeline.StartAsync(cts.Token);
        await Task.Delay(100);
        await pipeline.StopAsync(CancellationToken.None);

        dlq.Verify(d => d.HandleAsync(
            It.Is<DlqContext>(c => c.Stage == DlqStage.Deserialization),
            It.IsAny<CancellationToken>()), Times.AtLeastOnce);

        static async IAsyncEnumerable<SourceResult<string>> YieldError(
            [EnumeratorCancellation] CancellationToken ct = default)
        {
            yield return new SourceError<string>(
                new Exception("bad bytes"), "test-topic", null, new byte[] { 0xFF });
        }
    }

    [Fact]
    public async Task Pipeline_StopsWhenDlqReturnsStop()
    {
        var dlq = new Mock<IDlqHandler>();
        dlq.Setup(d => d.HandleAsync(It.IsAny<DlqContext>(), It.IsAny<CancellationToken>()))
           .ReturnsAsync(DlqDecision.Stop);

        var sourceMock = new Mock<IMessageSource<string>>();
        sourceMock.Setup(s => s.ReadAsync(It.IsAny<CancellationToken>()))
                  .Returns(YieldError());

        var sinkMock = new Mock<IEntitySink<string>>();
        var pipeline = BuildPipeline(sourceMock.Object, sinkMock.Object, dlq.Object);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await pipeline.StartAsync(cts.Token);
        await Task.Delay(500);

        // Sink should never have been called — pipeline stopped before flush
        sinkMock.Verify(
            s => s.WriteAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<CancellationToken>()),
            Times.Never);

        await pipeline.StopAsync(CancellationToken.None);

        static async IAsyncEnumerable<SourceResult<string>> YieldError(
            [EnumeratorCancellation] CancellationToken ct = default)
        {
            yield return new SourceError<string>(
                new Exception("fatal"), "test-topic", null, null);
        }
    }
}
