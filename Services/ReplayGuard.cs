using System;
using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using System.Threading;

namespace NetworkMonitor.Processor.Services;

/// <summary>
/// Rejects an exact replay of a signed message. The caller passes the verified
/// signature, optionally prefixed by the signature domain (for example
/// <c>backend:</c> or <c>authkey:</c>) so the two signature types never share a
/// key.
///
/// The guard keeps only hashes and is bounded. When the cap is reached the
/// oldest entries are evicted first. A replay after a process restart is not
/// detected until the signature is seen again; callers that need durability
/// across restarts should persist the hashes or add a signed timestamp.
/// </summary>
public sealed class ReplayGuard
{
    private const int DefaultMaxEntries = 100_000;
    private const int PruneInterval = 1_024;

    private readonly ConcurrentDictionary<string, DateTime> _seen = new(StringComparer.Ordinal);
    private readonly ConcurrentQueue<string> _insertionOrder = new();
    private readonly TimeSpan _window;
    private readonly int _maxEntries;
    private int _count;
    private int _addsSincePrune;

    public ReplayGuard() : this(TimeSpan.FromHours(24), DefaultMaxEntries) { }

    public ReplayGuard(TimeSpan window, int maxEntries)
    {
        if (window <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(window));
        if (maxEntries <= 0) throw new ArgumentOutOfRangeException(nameof(maxEntries));
        _window = window;
        _maxEntries = maxEntries;
    }

    /// <summary>Number of signatures currently retained.</summary>
    public int Count => Volatile.Read(ref _count);

    /// <summary>
    /// Returns true when the value was already accepted. The first call for a
    /// value returns false and records it.
    /// </summary>
    public bool IsReplay(string signature)
    {
        if (string.IsNullOrEmpty(signature)) return true;

        var key = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(signature)));
        var now = DateTime.UtcNow;

        if (!_seen.TryAdd(key, now)) return true;
        Interlocked.Increment(ref _count);
        _insertionOrder.Enqueue(key);

        if (Interlocked.Increment(ref _addsSincePrune) >= PruneInterval ||
            Volatile.Read(ref _count) >= _maxEntries)
        {
            Interlocked.Exchange(ref _addsSincePrune, 0);
            Prune(now);
        }
        return false;
    }

    private void Prune(DateTime now)
    {
        foreach (var entry in _seen)
        {
            if (now - entry.Value > _window && _seen.TryRemove(entry.Key, out _))
                Interlocked.Decrement(ref _count);
        }

        // Oldest first: the queue is in insertion order, so evicting from the
        // front keeps the most recent signatures.
        while (Volatile.Read(ref _count) > _maxEntries &&
               _insertionOrder.TryDequeue(out var oldest))
        {
            if (_seen.TryRemove(oldest, out _)) Interlocked.Decrement(ref _count);
        }

        // Drop leading keys already removed by the expiry pass.
        while (_insertionOrder.TryPeek(out var stale) && !_seen.ContainsKey(stale))
            _insertionOrder.TryDequeue(out _);
    }
}
