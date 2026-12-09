using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// Procedurally builds the wide space station (central ring corridor ≥150 m + rooms ≥12×12 m)
    /// and the outdoor launch site from primitives, and places the interactable task objects.
    /// </summary>
    public sealed class StationBuilder : MonoBehaviour
    {
        Transform stationRoot, launchRoot;
        public Transform LaunchSpawn;
        public Transform StationSpawn;

        public void BuildAll()
        {
            BuildLaunchSite();
            BuildStation();
        }

        public void SetPhase(int phase)
        {
            if (Camera.main == null) return;
            // Outdoor bright sky during launch; dark + emergency red inside the station.
            Camera.main.backgroundColor = phase == JupiterConfig.PhaseLaunch
                ? new Color(0.4f, 0.7f, 1f)
                : new Color(0.02f, 0.02f, 0.03f);
            launchRoot.gameObject.SetActive(phase == JupiterConfig.PhaseLaunch);
        }

        void BuildLaunchSite()
        {
            launchRoot = new GameObject("LaunchSite").transform;
            launchRoot.SetParent(transform, false);

            // Rocket + tower at origin of launch area.
            var rocket = new GameObject("Rocket");
            rocket.transform.SetParent(launchRoot, false);
            rocket.transform.position = new Vector3(0, 0, -70);
            var body = MakeBox(rocket.transform, new Vector3(6, 40, 6), new Vector3(0, 20, 0), new Color(0.9f, 0.9f, 0.95f));
            var nose = MakeBox(rocket.transform, new Vector3(4, 12, 4), new Vector3(0, 46, 0), new Color(0.8f, 0.2f, 0.2f));
            var tower = MakeBox(launchRoot, new Vector3(2, 50, 2), new Vector3(12, 25, -70), new Color(0.6f, 0.3f, 0.2f));
            MakeBox(launchRoot, new Vector3(30, 0.5f, 30), new Vector3(0, 0, -70), new Color(0.25f, 0.25f, 0.28f));

            // Ground command vehicle + staff (blocky NPCs).
            MakeBox(launchRoot, new Vector3(6, 3, 12), new Vector3(-16, 1.5f, -70), new Color(0.4f, 0.5f, 0.3f));
            for (int i = 0; i < 4; i++)
                MakeBox(launchRoot, new Vector3(0.5f, 1.7f, 0.5f), new Vector3(-20 + i * 2, 0.85f, -78), new Color(0.9f, 0.7f, 0.4f));

            // Spawn point at the launch pad.
            LaunchSpawn = new GameObject("LaunchSpawn").transform;
            LaunchSpawn.SetParent(launchRoot, false);
            LaunchSpawn.position = new Vector3(0, 0, -60);
        }

        void BuildStation()
        {
            stationRoot = new GameObject("Station").transform;
            stationRoot.SetParent(transform, false);

            var floorColor = new Color(0.22f, 0.24f, 0.28f);
            var wallColor = new Color(0.18f, 0.19f, 0.22f);

            // Central ring corridor: 48 box segments forming a ~24 m radius ring.
            int segs = 48;
            float radius = 24f;
            float corridorW = 6f;
            float corridorH = 4f;
            for (int i = 0; i < segs; i++)
            {
                float a0 = i / (float)segs * Mathf.PI * 2f;
                float a1 = (i + 1) / (float)segs * Mathf.PI * 2f;
                float aMid = (a0 + a1) / 2f;
                Vector3 center = new Vector3(Mathf.Cos(aMid) * radius, 0, Mathf.Sin(aMid) * radius);
                float segLen = radius * (a1 - a0);
                var floor = MakeBox(stationRoot, new Vector3(segLen, 0.3f, corridorW), center, floorColor);
                floor.transform.rotation = Quaternion.Euler(0, -aMid * Mathf.Rad2Deg + 90, 0);
                // Walls
                var outer = MakeBox(stationRoot, new Vector3(segLen, corridorH, 0.4f),
                    center + new Vector3(0, corridorH / 2, corridorW / 2), wallColor);
                outer.transform.rotation = floor.transform.rotation;
                var inner = MakeBox(stationRoot, new Vector3(segLen, corridorH, 0.4f),
                    center - new Vector3(0, corridorH / 2, corridorW / 2), wallColor);
                inner.transform.rotation = floor.transform.rotation;
                // Ceiling
                var ceil = MakeBox(stationRoot, new Vector3(segLen, 0.3f, corridorW),
                    center + new Vector3(0, corridorH, 0), wallColor);
                ceil.transform.rotation = floor.transform.rotation;
                // Red pipe + light strip every few segments.
                if (i % 4 == 0)
                {
                    MakeBox(stationRoot, new Vector3(segLen, 0.3f, 0.3f),
                        center + new Vector3(0, corridorH - 0.3f, corridorW / 2 - 0.5f), new Color(0.7f, 0.1f, 0.1f)).transform.rotation = floor.transform.rotation;
                    MakeBox(stationRoot, new Vector3(segLen, 0.15f, 0.15f),
                        center + new Vector3(0, corridorH - 0.1f, 0), new Color(0.5f, 0.5f, 0.5f)).transform.rotation = floor.transform.rotation;
                }
            }

            // Rooms: name, position (around ring), size, color accent.
            BuildRoom("Bridge", new Vector3(0, 0, 30), new Vector3(20, 5, 20), new Color(0.2f, 0.4f, 0.6f), 3);      // 驾驶舱
            BuildRoom("Archive", new Vector3(-24, 0, 24), new Vector3(14, 5, 14), new Color(0.5f, 0.4f, 0.2f), 0);    // 档案室
            BuildRoom("Storage", new Vector3(24, 0, 24), new Vector3(14, 5, 14), new Color(0.3f, 0.5f, 0.4f), 1);     // 储藏室
            BuildRoom("Reactor", new Vector3(-28, 0, 8), new Vector3(20, 8, 20), new Color(0.6f, 0.5f, 0.1f), 2);     // 反应堆室
            BuildRoom("Power", new Vector3(28, 0, 8), new Vector3(14, 5, 14), new Color(0.5f, 0.5f, 0.2f), 4);        // 配电室
            BuildRoom("Armory", new Vector3(-28, 0, -12), new Vector3(14, 5, 14), new Color(0.4f, 0.25f, 0.15f), -1); // 军械库
            BuildRoom("Hangar", new Vector3(0, 0, -10), new Vector3(22, 8, 22), new Color(0.35f, 0.35f, 0.45f), -1);  // 机库
            BuildRoom("Vent", new Vector3(28, 0, -12), new Vector3(14, 5, 14), new Color(0.3f, 0.3f, 0.35f), -1);     // 通风机房

            // Blackout interactables in the power room.
            PlaceBlackout(new Vector3(24, 1f, 6));

            StationSpawn = new GameObject("StationSpawn").transform;
            StationSpawn.SetParent(stationRoot, false);
            StationSpawn.position = new Vector3(0, 0, 20);
        }

        void BuildRoom(string name, Vector3 pos, Vector3 size, Color accent, int taskId)
        {
            var room = new GameObject(name);
            room.transform.SetParent(stationRoot, false);
            room.transform.position = pos;
            MakeBox(room.transform, new Vector3(size.x, 0.4f, size.z), Vector3.zero, new Color(0.2f, 0.2f, 0.24f));
            // Accent floor marker.
            MakeBox(room.transform, new Vector3(4, 0.05f, 4), new Vector3(0, 0.21f, 0), accent);
            // Walls (perimeter).
            float h = size.y;
            MakeBox(room.transform, new Vector3(size.x, h, 0.5f), new Vector3(0, h / 2, size.z / 2), new Color(0.16f, 0.17f, 0.2f));
            MakeBox(room.transform, new Vector3(size.x, h, 0.5f), new Vector3(0, h / 2, -size.z / 2), new Color(0.16f, 0.17f, 0.2f));
            MakeBox(room.transform, new Vector3(0.5f, h, size.z), new Vector3(size.x / 2, h / 2, 0), new Color(0.16f, 0.17f, 0.2f));
            MakeBox(room.transform, new Vector3(0.5f, h, size.z), new Vector3(-size.x / 2, h / 2, 0), new Color(0.16f, 0.17f, 0.2f));
            MakeBox(room.transform, new Vector3(size.x, 0.4f, size.z), new Vector3(0, h, 0), new Color(0.16f, 0.17f, 0.2f));

            // Task interactable.
            if (taskId >= 0 && taskId < 5)
            {
                var t = MakeBox(room.transform, new Vector3(1f, 1.2f, 1f), new Vector3(2, 0.6f, 0), accent);
                var inter = t.AddComponent<Interactable>();
                inter.taskId = taskId;
                inter.label = JupiterConfig.TaskNamesZh[taskId];
            }
        }

        void PlaceBlackout(Vector3 center)
        {
            for (int i = 0; i < 4; i++)
            {
                var t = MakeBox(stationRoot, new Vector3(0.6f, 1f, 0.4f), center + new Vector3(i * 2f, 0.5f, 0), new Color(0.8f, 0.6f, 0.1f));
                var inter = t.AddComponent<Interactable>();
                inter.taskId = i;
                inter.label = i < 3 ? "电闸 " + (i + 1) : "保险丝";
            }
        }

        GameObject MakeBox(Transform parent, Vector3 size, Vector3 localPos, Color color)
        {
            var go = GameObject.CreatePrimitive(PrimitiveType.Cube);
            go.transform.SetParent(parent, false);
            go.transform.localScale = size;
            go.transform.localPosition = localPos;
            go.name = "Box";
            var mr = go.GetComponent<Renderer>();
            mr.sharedMaterial = new Material(Shader.Find("Standard")) { color = color };
            return go;
        }
    }
}
