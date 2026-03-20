namespace Flowbee.Sinks.Email;

public sealed class EmailSinkOptions
{
    // ── SMTP ─────────────────────────────────────────────────────────────────
    public string SmtpHost     { get; set; } = "localhost";
    public int    SmtpPort     { get; set; } = 587;
    public bool   UseSsl       { get; set; } = true;
    public string Username     { get; set; } = string.Empty;
    public string Password     { get; set; } = string.Empty;

    // ── Addressing ────────────────────────────────────────────────────────────
    public string FromAddress   { get; set; } = string.Empty;
    public string FromName      { get; set; } = "Flowbee";
    public IReadOnlyList<string> ToAddresses { get; set; } = Array.Empty<string>();

    // ── Content ───────────────────────────────────────────────────────────────

    /// <summary>
    /// Subject template. {PipelineName} and {Count} are replaced at send time.
    /// </summary>
    public string SubjectTemplate { get; set; } = "[Flowbee:{PipelineName}] {Count} new item(s)";

    /// <summary>
    /// Whether to send one email per entity or aggregate the batch.
    /// </summary>
    public AggregationMode Aggregation { get; set; } = AggregationMode.PerBatch;

    /// <summary>Pipeline name injected into the subject template.</summary>
    public string PipelineName { get; set; } = "default";
}
