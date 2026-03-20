using Xunit;
using Flowbee.Core.Abstractions;
using Flowbee.Core.Pipeline;
using Moq;

namespace Flowbee.Core.Tests;

public class CompositeSinkTests
{
    [Fact]
    public async Task WriteAsync_CallsAllSinks()
    {
        var sink1 = new Mock<IEntitySink<string>>();
        var sink2 = new Mock<IEntitySink<string>>();
        sink1.Setup(s => s.WriteAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<CancellationToken>()))
             .Returns(Task.CompletedTask);
        sink2.Setup(s => s.WriteAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<CancellationToken>()))
             .Returns(Task.CompletedTask);

        var composite = new CompositeSink<string>(new[] { sink1.Object, sink2.Object });
        var batch = new List<string> { "a", "b" };

        await composite.WriteAsync(batch, CancellationToken.None);

        sink1.Verify(s => s.WriteAsync(batch, It.IsAny<CancellationToken>()), Times.Once);
        sink2.Verify(s => s.WriteAsync(batch, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task WriteAsync_WhenOneSinkThrows_PropagatesException()
    {
        var good = new Mock<IEntitySink<string>>();
        good.Setup(s => s.WriteAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var bad = new Mock<IEntitySink<string>>();
        bad.Setup(s => s.WriteAsync(It.IsAny<IReadOnlyList<string>>(), It.IsAny<CancellationToken>()))
           .ThrowsAsync(new InvalidOperationException("sink failed"));

        var composite = new CompositeSink<string>(new[] { good.Object, bad.Object });

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => composite.WriteAsync(new[] { "x" }, CancellationToken.None));
    }
}
