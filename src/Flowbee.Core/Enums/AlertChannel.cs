namespace Flowbee.Core.Enums;

/// <summary>
/// One or more alert channels. Combine with the | operator.
/// </summary>
[Flags]
public enum AlertChannel
{
    None    = 0,
    Log     = 1,
    Email   = 2,
    Slack   = 4,
    Webhook = 8,
}
