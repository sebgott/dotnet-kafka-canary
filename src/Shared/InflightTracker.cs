using System.Collections.Concurrent;
using System.Diagnostics;
using Prometheus;

namespace dotnet_kafka_canary.Shared;

/// <summary>Tracks messages that have been sent but not yet received back by the canary.</summary>
public sealed class InflightTracker(Gauge inflightGauge)
{
    private readonly ConcurrentDictionary<Guid, InflightMessage> _inflight = new();

    public int Count => _inflight.Count;

    public InflightMessage Add(Guid messageId)
    {
        var inflight = new InflightMessage(Stopwatch.GetTimestamp());
        _inflight[messageId] = inflight;
        UpdateGauge();
        return inflight;
    }

    public bool TryComplete(Guid messageId, out InflightMessage inflight)
    {
        var removed = _inflight.TryRemove(messageId, out inflight!);
        if (removed)
            UpdateGauge();
        return removed;
    }

    public void Remove(Guid messageId)
    {
        _inflight.TryRemove(messageId, out _);
        UpdateGauge();
    }

    /// <summary>Removes and returns messages acknowledged longer than <paramref name="timeout"/> ago.</summary>
    public IReadOnlyList<Guid> RemoveExpired(TimeSpan timeout)
    {
        var expired = new List<Guid>();
        foreach (var (messageId, inflight) in _inflight)
        {
            var ackedTimestamp = inflight.AckedTimestamp;
            if (ackedTimestamp == 0 || Stopwatch.GetElapsedTime(ackedTimestamp) < timeout)
                continue;

            if (_inflight.TryRemove(messageId, out _))
                expired.Add(messageId);
        }

        UpdateGauge();
        return expired;
    }

    private void UpdateGauge() => inflightGauge.Set(_inflight.Count);
}

public sealed class InflightMessage(long producedTimestamp)
{
    private long _ackedTimestamp;

    public long ProducedTimestamp { get; } = producedTimestamp;

    public long AckedTimestamp
    {
        get => Volatile.Read(ref _ackedTimestamp);
        set => Volatile.Write(ref _ackedTimestamp, value);
    }
}
