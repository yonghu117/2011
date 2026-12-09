using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// Runtime entry point. Creates the persistent GameRoot with every subsystem, wires
    /// references, builds the station/launch site, and spawns the local first-person player.
    /// </summary>
    public sealed class JupiterBootstrap : MonoBehaviour
    {
        [RuntimeInitializeOnLoadMethod(RuntimeInitializeLoadType.AfterSceneLoad)]
        static void Init()
        {
            if (FindFirstObjectByType<JupiterBootstrap>() != null) return;
            var go = new GameObject("GameRoot");
            DontDestroyOnLoad(go);
            go.AddComponent<JupiterBootstrap>();
        }

        void Awake()
        {
            var session = gameObject.AddComponent<GameSession>();
            gameObject.AddComponent<OnlineManager>();
            var flow = gameObject.AddComponent<GameFlow>();
            var ui = gameObject.AddComponent<UIRoot>();
            var players = gameObject.AddComponent<PlayerRegistry>();
            var keys = gameObject.AddComponent<KeyRoster>();
            var minigames = gameObject.AddComponent<MinigameController>();
            var audio = gameObject.AddComponent<AudioManager>();
            var station = gameObject.AddComponent<StationBuilder>();

            flow.UI = ui;
            flow.Players = players;
            flow.Keys = keys;
            flow.Station = station;
            flow.Minigames = minigames;
            flow.Audio = audio;
        }

        void Start()
        {
            SetupLighting();
            var station = GameFlow.Instance?.Station;
            station?.BuildAll();

            // Spawn the local player at the launch site.
            var spawn = station != null && station.LaunchSpawn != null
                ? station.LaunchSpawn.position
                : new Vector3(0, 0, -60);
            PlayerRegistry.Instance?.SpawnLocal(spawn);

            // Initial phase.
            GameFlow.Instance?.Station?.SetPhase(JupiterConfig.PhaseLaunch);
        }

        void SetupLighting()
        {
            RenderSettings.ambientLight = new Color(0.16f, 0.16f, 0.18f);
            var sun = new GameObject("Sun");
            var l = sun.AddComponent<Light>();
            l.type = LightType.Directional;
            l.intensity = 0.45f;
            l.color = new Color(0.9f, 0.92f, 1f);
            sun.transform.rotation = Quaternion.Euler(55f, -30f, 0f);
        }
    }
}
