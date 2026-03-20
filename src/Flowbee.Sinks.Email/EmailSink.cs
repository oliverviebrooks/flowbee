using System.Net;
using System.Net.Mail;
using System.Text.Json;
using Flowbee.Core.Abstractions;
using Microsoft.Extensions.Logging;

namespace Flowbee.Sinks.Email;

public sealed class EmailSink<TEntity> : IEntitySink<TEntity>
{
    private static readonly JsonSerializerOptions _pretty = new() { WriteIndented = true };

    private readonly EmailSinkOptions _opts;
    private readonly ILogger<EmailSink<TEntity>> _logger;

    public EmailSink(EmailSinkOptions opts, ILogger<EmailSink<TEntity>> logger)
    {
        _opts   = opts;
        _logger = logger;
    }

    public async Task WriteAsync(IReadOnlyList<TEntity> batch, CancellationToken ct)
    {
        if (batch.Count == 0) return;

        using var client = BuildSmtpClient();

        if (_opts.Aggregation == AggregationMode.PerBatch)
        {
            await SendBatchEmailAsync(client, batch, ct);
        }
        else
        {
            foreach (var entity in batch)
                await SendEntityEmailAsync(client, entity, ct);
        }
    }

    private async Task SendBatchEmailAsync(
        SmtpClient client,
        IReadOnlyList<TEntity> batch,
        CancellationToken ct)
    {
        var subject = BuildSubject(batch.Count);
        var body    = JsonSerializer.Serialize(batch, _pretty);
        using var msg = BuildMessage(subject, body);
        await client.SendMailAsync(msg, ct);
        _logger.LogDebug("[EmailSink] Sent batch email ({Count} entities).", batch.Count);
    }

    private async Task SendEntityEmailAsync(SmtpClient client, TEntity entity, CancellationToken ct)
    {
        var subject = BuildSubject(1);
        var body    = JsonSerializer.Serialize(entity, _pretty);
        using var msg = BuildMessage(subject, body);
        await client.SendMailAsync(msg, ct);
    }

    private SmtpClient BuildSmtpClient()
    {
        var c = new SmtpClient(_opts.SmtpHost, _opts.SmtpPort)
        {
            EnableSsl   = _opts.UseSsl,
            Credentials = new NetworkCredential(_opts.Username, _opts.Password),
        };
        return c;
    }

    private MailMessage BuildMessage(string subject, string body)
    {
        var msg = new MailMessage
        {
            From       = new MailAddress(_opts.FromAddress, _opts.FromName),
            Subject    = subject,
            Body       = body,
            IsBodyHtml = false,
        };

        foreach (var to in _opts.ToAddresses)
            msg.To.Add(to);

        return msg;
    }

    private string BuildSubject(int count)
        => _opts.SubjectTemplate
            .Replace("{PipelineName}", _opts.PipelineName)
            .Replace("{Count}", count.ToString());
}
