using System.Threading.Channels;
using Microsoft.EntityFrameworkCore;

namespace Peikon.Fraud.Infrastructure;

/// <summary>
/// Decouples fraud-log persistence from the gRPC hot path: Score() enqueues
/// and returns inside its latency budget; this background service drains the
/// bounded channel in batches. Back-pressure policy: when the channel is
/// full, the oldest waiting entry is dropped (scoring availability beats log
/// completeness; the decision itself was already returned). By that same
/// policy fraud_logs is observability-only (B7): controls read the durable
/// daily_volumes aggregate, never this lossy stream.
/// </summary>
public sealed class FraudLogWriter : BackgroundService
{
    private readonly IServiceScopeFactory _scopes;
    private readonly ILogger<FraudLogWriter> _log;
    private long _dropped;

    // DropOldest evicts inside TryWrite (which then reports success), so the
    // itemDropped callback is the only place an eviction is observable.
    private readonly Channel<FraudLog> _channel;

    public FraudLogWriter(IServiceScopeFactory scopes, ILogger<FraudLogWriter> log) : this(scopes, log, capacity: 2048)
    {
    }

    internal FraudLogWriter(IServiceScopeFactory scopes, ILogger<FraudLogWriter> log, int capacity)
    {
        _scopes = scopes;
        _log = log;
        _channel = Channel.CreateBounded<FraudLog>(
            new BoundedChannelOptions(capacity) { FullMode = BoundedChannelFullMode.DropOldest },
            entry =>
            {
                var total = Interlocked.Increment(ref _dropped);
                if (total == 1 || total % 500 == 0)
                {
                    _log.LogWarning("fraud log channel full — dropped entry for {PaymentId} ({Total} dropped since start)",
                        entry.PaymentId, total);
                }
            });
    }

    public long DroppedCount => Interlocked.Read(ref _dropped);

    public void Enqueue(FraudLog entry) => _channel.Writer.TryWrite(entry);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var batch = new List<FraudLog>(100);
        while (await _channel.Reader.WaitToReadAsync(ct).ConfigureAwait(false))
        {
            batch.Clear();
            while (batch.Count < 100 && _channel.Reader.TryRead(out var entry))
            {
                batch.Add(entry);
            }
            try
            {
                await using var scope = _scopes.CreateAsyncScope();
                var db = scope.ServiceProvider.GetRequiredService<FraudDbContext>();
                db.FraudLogs.AddRange(batch);
                await db.SaveChangesAsync(ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _log.LogError(ex, "fraud log batch persist failed ({Count} entries lost)", batch.Count);
            }
        }
    }
}
