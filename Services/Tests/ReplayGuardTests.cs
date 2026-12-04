using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace NetworkMonitor.Processor.Services;

public class ReplayGuardTests
{
    [Fact]
    public void FirstUseIsAcceptedAndDuplicateIsRejected()
    {
        var guard = new ReplayGuard();

        Assert.False(guard.IsReplay("backend:signature-a"));
        Assert.True(guard.IsReplay("backend:signature-a"));
    }

    [Fact]
    public void DomainsAreIndependent()
    {
        var guard = new ReplayGuard();

        Assert.False(guard.IsReplay("backend:same"));
        Assert.False(guard.IsReplay("authkey:same"));
        Assert.True(guard.IsReplay("backend:same"));
        Assert.True(guard.IsReplay("authkey:same"));
    }

    [Fact]
    public void EmptyValueIsRejected()
    {
        var guard = new ReplayGuard();

        Assert.True(guard.IsReplay(""));
        Assert.True(guard.IsReplay(null!));
    }

    [Fact]
    public async Task ConcurrentUseAcceptsExactlyOne()
    {
        var guard = new ReplayGuard();
        var accepted = 0;

        await Task.WhenAll(Enumerable.Range(0, 32).Select(_ => Task.Run(() =>
        {
            if (!guard.IsReplay("backend:same")) Interlocked.Increment(ref accepted);
        })));

        Assert.Equal(1, accepted);
    }

    [Fact]
    public void OldestEntriesAreEvictedWhenCapIsReached()
    {
        var guard = new ReplayGuard(TimeSpan.FromHours(1), maxEntries: 3);

        Assert.False(guard.IsReplay("a"));
        Assert.False(guard.IsReplay("b"));
        Assert.False(guard.IsReplay("c"));
        Assert.False(guard.IsReplay("d"));

        // "a" was the oldest and has been evicted, so it is accepted again.
        Assert.False(guard.IsReplay("a"));
        // "d" is still retained.
        Assert.True(guard.IsReplay("d"));
    }
}
