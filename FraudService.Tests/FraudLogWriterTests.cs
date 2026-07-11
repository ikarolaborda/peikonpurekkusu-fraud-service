using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Peikon.Fraud.Infrastructure;
using System.Text.Json;
using Xunit;

namespace Peikon.Fraud.Tests;

public class FraudLogWriterTests
{
    private static FraudLog Entry(string paymentId) => new()
    {
        PaymentId = paymentId,
        UserId = "u1",
        Decision = "approve",
        RiskScore = 10,
        ModelVersion = "test",
        FeaturesSnapshot = JsonSerializer.SerializeToDocument(new { }),
        RuleOutcomes = JsonSerializer.SerializeToDocument(new { }),
    };

    private static FraudLogWriter Writer(int capacity) => new(
        new ServiceCollection().BuildServiceProvider().GetRequiredService<IServiceScopeFactory>(),
        NullLogger<FraudLogWriter>.Instance,
        capacity);

    [Fact]
    public void It_counts_evictions_when_the_channel_overflows()
    {
        var writer = Writer(capacity: 4);

        for (var i = 0; i < 10; i++)
        {
            writer.Enqueue(Entry($"p{i}"));
        }

        // DropOldest evicts silently inside TryWrite; only the itemDropped
        // callback sees it. 10 writes into capacity 4 must evict 6.
        Assert.Equal(6, writer.DroppedCount);
    }

    [Fact]
    public void It_does_not_count_drops_below_capacity()
    {
        var writer = Writer(capacity: 4);

        for (var i = 0; i < 4; i++)
        {
            writer.Enqueue(Entry($"p{i}"));
        }

        Assert.Equal(0, writer.DroppedCount);
    }
}
