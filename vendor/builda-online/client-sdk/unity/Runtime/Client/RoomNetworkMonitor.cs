using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;

namespace Cysj.Online
{
    /// <summary>Cached measurements of the current Room connection. Missing measurements are null.</summary>
    public sealed class RoomNetworkStatus
    {
        internal object ConnectionIdentity { get; set; }
        public string RoomId { get; internal set; }
        public string Region { get; internal set; }
        public string ClusterId { get; internal set; }
        public string Status { get; internal set; }
        public long? RttMs { get; internal set; }
        public long? LastRttMs { get; internal set; }
        public long? JitterMs { get; internal set; }
        public double? ProbeTimeoutRate { get; internal set; }
        public long? SampleAgeMs { get; internal set; }
    }

    internal sealed class RoomNetworkMonitor
    {
        private sealed class Sample { internal long At; internal double Rtt; }
        private sealed class Result { internal long At; internal bool Timeout; }
        private sealed class State
        {
            internal object Identity;
            internal string Region;
            internal string ClusterId;
            internal string Phase, Emitted = "", Nonce;
            internal long Next, Published = -5000, Started;
            internal readonly List<Sample> Samples = new List<Sample>();
            internal readonly List<Result> Results = new List<Result>();
            internal double? Smooth, Jitter;
        }
        private readonly object gate = new object();
        private readonly Dictionary<string, State> rooms = new Dictionary<string, State>();
        private readonly Func<long> now;
        private long sequence;
        internal RoomNetworkMonitor(Func<long> clock = null)
        {
            now = clock ?? (() => (long)(Stopwatch.GetTimestamp() * (1000.0 / Stopwatch.Frequency)));
        }
        private static string ConnectionLabel(string value) => !string.IsNullOrEmpty(value) && value.Length <= 32
            && value.All(c => c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_') ? value : null;
        internal void Start(string roomId, object identity, bool local = false, string region = null, string clusterId = null)
        {
            lock (gate) rooms[roomId] = new State { Identity = identity, Region = local ? null : ConnectionLabel(region),
                ClusterId = local ? null : ConnectionLabel(clusterId), Phase = local ? "unavailable" : "measuring", Next = now() };
        }
        internal void Suspend(string roomId)
        {
            lock (gate) if (rooms.TryGetValue(roomId, out var s))
            {
                s.Phase = "reconnecting"; s.Nonce = null; s.Samples.Clear(); s.Results.Clear(); s.Smooth = s.Jitter = null;
            }
        }
        internal RoomNetworkStatus Remove(string roomId) { lock (gate) { rooms.Remove(roomId); return Get(roomId); } }
        internal bool IsCurrent(string roomId, object identity) { lock (gate) return rooms.TryGetValue(roomId, out var s) && ReferenceEquals(s.Identity, identity); }
        internal string[] RoomIds() { lock (gate) return rooms.Keys.ToArray(); }
        internal void Clear() { lock (gate) rooms.Clear(); }
        private static long Round(double value) => (long)Math.Floor(value + .5);
        internal RoomNetworkStatus Get(string roomId)
        {
            lock (gate)
            {
                rooms.TryGetValue(roomId, out var s);
                var time = now();
                var last = s?.Samples.LastOrDefault(v => time - v.At <= 60000);
                long? age = last == null ? (long?)null : Math.Max(0, time - last.At);
                var results = s?.Results.Where(v => time - v.At <= 60000).ToArray() ?? Array.Empty<Result>();
                var status = s == null ? "closed" : s.Phase == "reconnecting" || s.Phase == "unavailable" ? s.Phase
                    : age.HasValue ? age.Value < 15000 ? "ready" : "stale" : results.Length > 0 ? "unavailable" : "measuring";
                return new RoomNetworkStatus { ConnectionIdentity = s?.Identity, RoomId = roomId, Status = status,
                    Region = s?.Phase != "reconnecting" ? s?.Region : null,
                    ClusterId = s?.Phase != "reconnecting" ? s?.ClusterId : null,
                    RttMs = status == "ready" ? Round(s.Smooth.Value) : (long?)null,
                    LastRttMs = last == null ? (long?)null : Round(last.Rtt),
                    JitterMs = last == null ? (long?)null : Round(s.Jitter.Value),
                    ProbeTimeoutRate = results.Length == 0 ? (double?)null : (double)results.Count(v => v.Timeout) / results.Length,
                    SampleAgeMs = age };
            }
        }
        internal void Tick(string roomId, Action<string> send, object identity = null)
        {
            lock (gate)
            {
                if (!rooms.TryGetValue(roomId, out var s) || (identity != null && !ReferenceEquals(identity, s.Identity)) || s.Phase == "reconnecting" || s.Phase == "unavailable") return;
                var time = now();
                s.Samples.RemoveAll(v => time - v.At > 60000);
                s.Results.RemoveAll(v => time - v.At > 60000);
                if (s.Nonce != null && time - s.Started >= 2500)
                { s.Results.Add(new Result { At = time, Timeout = true }); s.Nonce = null; }
                if (time < s.Next) return;
                s.Next = time + 3000; s.Started = time; s.Nonce = "network-" + ++sequence;
                try { send(s.Nonce); }
                catch { s.Nonce = null; s.Results.Add(new Result { At = time, Timeout = true }); }
                if (s.Results.Count > 32) s.Results.RemoveRange(0, s.Results.Count - 32);
            }
        }
        internal bool Pong(string roomId, object identity, string nonce)
        {
            lock (gate)
            {
                var time = now();
                if (!rooms.TryGetValue(roomId, out var s) || !ReferenceEquals(s.Identity, identity) || s.Nonce == null || s.Nonce != nonce || time - s.Started >= 2500) return false;
                var rtt = Math.Max(0, time - s.Started);
                var previous = s.Samples.LastOrDefault();
                var fresh = previous != null && time - previous.At < 15000;
                if (!fresh) { s.Samples.Clear(); s.Smooth = s.Jitter = null; }
                var delta = fresh ? Math.Abs(rtt - previous.Rtt) : 0;
                s.Smooth = s.Smooth.HasValue ? s.Smooth.Value * .8 + rtt * .2 : rtt;
                s.Jitter = s.Jitter.HasValue ? s.Jitter.Value * .8 + delta * .2 : delta;
                s.Samples.Add(new Sample { At = time, Rtt = rtt });
                s.Results.Add(new Result { At = time, Timeout = false });
                if (s.Samples.Count > 32) s.Samples.RemoveAt(0);
                if (s.Results.Count > 32) s.Results.RemoveAt(0);
                s.Nonce = null;
                return true;
            }
        }
        internal RoomNetworkStatus Publication(string roomId)
        {
            lock (gate)
            {
                if (!rooms.TryGetValue(roomId, out var s)) return null;
                var value = Get(roomId); var time = now();
                if (value.Status == s.Emitted && time - s.Published < 5000) return null;
                s.Emitted = value.Status; s.Published = time; return value;
            }
        }
    }
}
