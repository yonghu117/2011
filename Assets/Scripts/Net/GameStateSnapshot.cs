using Newtonsoft.Json.Linq;

namespace Jupiter2011
{
    /// <summary>Typed read view over the Room's authoritative state JSON (camelCase).</summary>
    public sealed class GameStateSnapshot
    {
        public JObject Raw { get; private set; } = new JObject();

        public void Set(JObject raw) { Raw = raw ?? new JObject(); }

        public int Phase => Int("phase");
        public string HostId => Str("hostId");
        public int Difficulty => Int("difficulty");
        public int CountdownMs => Int("countdownMs");
        public int BlackboxRemainingMs => Int("blackboxRemainingMs");
        public int GuardRemainingMs => Int("guardRemainingMs");
        public int EscapeCountdownMs => Int("escapeCountdownMs");
        public int EscapeProgress => Int("escapeProgress");
        public long EscapeSeed => Long("escapeSeed");
        public int BlackoutStep => Int("blackoutStep");
        public JObject Players => (JObject)Raw["players"] ?? new JObject();
        public JObject Keys => (JObject)Raw["keys"] ?? new JObject();
        public JArray Tasks => (JArray)Raw["tasks"] ?? new JArray();
        public JObject Settlement => (JObject)Raw["settlement"] ?? new JObject();
        public bool SettlementSuccess => (bool?)Settlement["success"] ?? false;
        public string SettlementReason => (string)Settlement["reason"] ?? "";

        int Int(string k) => (int?)Raw[k] ?? 0;
        long Long(string k) => (long?)Raw[k] ?? 0;
        string Str(string k) => (string)Raw[k] ?? "";
    }
}
