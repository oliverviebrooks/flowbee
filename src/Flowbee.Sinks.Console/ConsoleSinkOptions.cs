using Flowbee.Core.Enums;

namespace Flowbee.Sinks.Console;

public sealed class ConsoleSinkOptions
{
    /// <summary>Json (compact) or PrettyJson (indented).</summary>
    public ConsoleOutputFormat Format { get; set; } = ConsoleOutputFormat.PrettyJson;

    /// <summary>Optional prefix printed before each entity.</summary>
    public string? LinePrefix { get; set; }
}
