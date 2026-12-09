namespace Cysj.Online
{
    /// <summary>Coalesces refreshes and fences results started before a network change.</summary>
    internal sealed class NetworkProbeSchedule
    {
        private readonly object gate = new object();
        private string environment;
        private long generation;
        private long nextRefresh;

        internal bool Observe(string value)
        {
            lock (gate)
            {
                if (environment == value) return false;
                var changed = environment != null;
                environment = value;
                if (changed) { generation++; nextRefresh = 0; }
                return changed;
            }
        }

        internal void Invalidate() { lock (gate) { generation++; nextRefresh = 0; } }
        internal bool Due(long now) { lock (gate) return now >= nextRefresh; }
        internal long Begin(long now) { lock (gate) { nextRefresh = now + 600000; return generation; } }
        internal bool IsCurrent(long value) { lock (gate) return value == generation; }
    }
}
