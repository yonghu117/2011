using System.Collections.Generic;
using Newtonsoft.Json.Linq;
using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// Maintains the set of live Key monsters from the authoritative Room state and forwards
    /// hit/death events to their visual instances.
    /// </summary>
    public sealed class KeyRoster : MonoBehaviour
    {
        readonly Dictionary<int, KeyMonster> keys = new();

        public void Sync(GameStateSnapshot s)
        {
            var data = s.Keys;
            var seen = new HashSet<int>();
            foreach (var kv in data)
            {
                var j = kv.Value as JObject;
                if (j == null) continue;
                int id = (int?)j["id"] ?? 0;
                if (id == 0 && !int.TryParse(kv.Key, out id)) id = kv.Key.GetHashCode();
                seen.Add(id);
                if (!keys.TryGetValue(id, out var km))
                {
                    var go = new GameObject("Key_" + id);
                    km = go.AddComponent<KeyMonster>();
                    bool elite = (bool?)j["elite"] ?? false;
                    float x = (float?)j["x"] ?? 0;
                    float z = (float?)j["z"] ?? 0;
                    km.Build(id, elite, new Vector3(x, 0, z));
                    keys[id] = km;
                }
                km.Sync(j);
            }

            // Remove keys no longer in state (already shattered locally on death, but be safe).
            var dead = new List<int>();
            foreach (var id in keys.Keys)
                if (!seen.Contains(id)) dead.Add(id);
            foreach (var id in dead)
            {
                if (keys[id] != null) Destroy(keys[id].gameObject);
                keys.Remove(id);
            }
        }

        public void OnHit(JObject m)
        {
            int keyId = (int?)m["keyId"] ?? -1;
            int dmg = (int?)m["damage"] ?? 0;
            bool killed = (bool?)m["killed"] ?? false;
            if (keys.TryGetValue(keyId, out var km))
            {
                if (killed) { km.Shatter(); keys.Remove(keyId); }
                else km.ShowDamage(dmg);
            }
        }

        public void OnKeyDied(JObject m)
        {
            int keyId = (int?)m["keyId"] ?? -1;
            if (keys.TryGetValue(keyId, out var km))
            {
                km.Shatter();
                keys.Remove(keyId);
            }
        }

        public void SetPhase(int phase)
        {
            // Clear keys when leaving threat phases.
            bool threat = phase == JupiterConfig.PhaseStation || phase == JupiterConfig.PhaseBlackout
                || phase == JupiterConfig.PhaseGuard || phase == JupiterConfig.PhaseEscape;
            if (!threat)
            {
                foreach (var km in keys.Values) if (km != null) Destroy(km.gameObject);
                keys.Clear();
            }
        }
    }
}
