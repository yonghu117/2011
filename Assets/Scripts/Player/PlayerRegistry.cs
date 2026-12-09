using System.Collections.Generic;
using Newtonsoft.Json.Linq;
using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// Manages the local first-person player and every remote blocky avatar, syncing their
    /// positions, class colors, name tags, downed/dead states and Builda avatars from Room state.
    /// </summary>
    public sealed class PlayerRegistry : MonoBehaviour
    {
        public GameObject localPlayer;
        public FpsController localController;
        public WeaponController localWeapon;

        readonly Dictionary<string, RemotePlayer> remotes = new();

        class RemotePlayer
        {
            public RobloxAvatar avatar;
            public TextMesh nameTag;
            public Vector3 targetPos;
            public float targetRotY;
            public int classId = -1;
            public bool hasPos;
            public string lastAvatarUrl;
        }

        public void SpawnLocal(Vector3 at)
        {
            localPlayer = new GameObject("LocalPlayer");
            var cc = localPlayer.AddComponent<CharacterController>();
            cc.height = 1.7f; cc.center = new Vector3(0, 0.85f, 0);
            localPlayer.transform.position = at;

            var camGO = new GameObject("MainCamera");
            camGO.tag = "MainCamera";
            camGO.transform.SetParent(localPlayer.transform, false);
            camGO.transform.localPosition = new Vector3(0, 1.7f, 0);
            var cam = camGO.AddComponent<Camera>();
            cam.fieldOfView = 75f;
            cam.nearClipPlane = 0.05f;
            camGO.AddComponent<AudioListener>();

            var arms = new GameObject("Arms");
            arms.transform.SetParent(camGO.transform, false);

            localController = localPlayer.AddComponent<FpsController>();
            localController.cam = cam;
            localController.armsRoot = arms.transform;

            localWeapon = localPlayer.AddComponent<WeaponController>();
            localWeapon.cam = cam;
            localWeapon.armsRoot = arms.transform;

            var inter = localPlayer.AddComponent<Interactor>();
            inter.cam = cam;

            if (GameFlow.Instance != null) GameFlow.Instance.SendMove(at, 0);
        }

        public void Sync(GameStateSnapshot s)
        {
            var players = s.Players;
            string myId = GameSession.Instance.MyUserId;

            foreach (var kv in players)
            {
                string id = kv.Key;
                var p = kv.Value as JObject;
                if (p == null) continue;

                if (id == myId)
                {
                    SyncLocal(p);
                    continue;
                }
                if (!remotes.TryGetValue(id, out var rp))
                {
                    rp = CreateRemote(id);
                    remotes[id] = rp;
                }
                SyncRemote(rp, id, p);
            }
        }

        void SyncLocal(JObject p)
        {
            int classId = (int?)p["classId"] ?? -1;
            bool downed = (bool?)p["downed"] ?? false;
            bool alive = (bool?)p["alive"] ?? true;
            if (!alive) UIRoot.Instance?.ShowDeathOverlay(true);
            else UIRoot.Instance?.ShowDeathOverlay(downed);
        }

        void SyncRemote(RemotePlayer rp, string id, JObject p)
        {
            int classId = (int?)p["classId"] ?? -1;
            if (classId != rp.classId && classId >= 0)
            {
                rp.classId = classId;
                Rebuild(rp, id, classId);
            }
            float x = (float?)p["x"] ?? 0;
            float z = (float?)p["z"] ?? 0;
            float rotY = (float?)p["rotY"] ?? 0;
            if (!rp.hasPos)
            {
                rp.targetPos = new Vector3(x, 0, z);
                rp.avatar.transform.position = rp.targetPos;
                rp.hasPos = true;
            }
            else
            {
                rp.targetPos = new Vector3(x, 0, z);
                rp.targetRotY = rotY;
            }
            bool downed = (bool?)p["downed"] ?? false;
            bool alive = (bool?)p["alive"] ?? true;
            rp.avatar.gameObject.SetActive(true);
            rp.avatar.Animate(downed || !alive ? 0 : 1f, Time.time);
            if (!alive) rp.nameTag.text = rp.nameTag.text + " †";
        }

        RemotePlayer CreateRemote(string id)
        {
            var go = new GameObject("Avatar_" + id);
            var av = go.AddComponent<RobloxAvatar>();
            av.Build(-1, null);

            var nt = new GameObject("NameTag");
            nt.transform.SetParent(go.transform, false);
            nt.transform.localPosition = new Vector3(0, 2.1f, 0);
            var tm = nt.AddComponent<TextMesh>();
            tm.characterSize = 0.08f;
            tm.fontSize = 48;
            tm.anchor = TextAnchor.MiddleCenter;
            tm.alignment = TextAlignment.Center;
            tm.font = Fonts.Get();
            tm.color = Color.white;
            var profile = GameSession.Instance.ProfileFor(id);
            tm.text = profile.nickname;

            var rp = new RemotePlayer { avatar = av, nameTag = tm };
            ApplyProfile(rp, id, profile);
            return rp;
        }

        void Rebuild(RemotePlayer rp, string id, int classId)
        {
            var t = rp.avatar.transform.position;
            var rot = rp.avatar.transform.rotation;
            Destroy(rp.avatar.gameObject);
            var go = new GameObject("Avatar_" + id);
            go.transform.position = t;
            go.transform.rotation = rot;
            var av = go.AddComponent<RobloxAvatar>();
            var profile = GameSession.Instance.ProfileFor(id);
            av.Build(classId, GameSession.Instance.AvatarFor(profile.avatarUrl));
            rp.avatar = av;

            // Re-attach name tag (was destroyed with old root).
            var nt = new GameObject("NameTag");
            nt.transform.SetParent(go.transform, false);
            nt.transform.localPosition = new Vector3(0, 2.1f, 0);
            var tm = nt.AddComponent<TextMesh>();
            tm.characterSize = 0.08f; tm.fontSize = 48;
            tm.anchor = TextAnchor.MiddleCenter; tm.alignment = TextAlignment.Center;
            tm.font = Fonts.Get(); tm.color = Color.white;
            tm.text = profile.nickname;
            rp.nameTag = tm;
        }

        void ApplyProfile(RemotePlayer rp, string id, PlayerProfile profile)
        {
            rp.nameTag.text = profile.nickname;
            rp.lastAvatarUrl = profile.avatarUrl;
            var tex = GameSession.Instance.AvatarFor(profile.avatarUrl);
            if (tex != null) rp.avatar.SetFace(tex);
        }

        void Update()
        {
            foreach (var rp in remotes.Values)
            {
                if (rp.hasPos)
                {
                    rp.avatar.transform.position = Vector3.Lerp(rp.avatar.transform.position, rp.targetPos, 12f * Time.deltaTime);
                    rp.avatar.transform.rotation = Quaternion.Slerp(rp.avatar.transform.rotation,
                        Quaternion.Euler(0, rp.targetRotY, 0), 12f * Time.deltaTime);
                    rp.nameTag.transform.rotation = Quaternion.identity;
                }
            }
        }

        void LateUpdate()
        {
            // Billboard name tags toward the camera.
            if (Camera.main == null) return;
            foreach (var rp in remotes.Values)
                rp.nameTag.transform.rotation = Quaternion.LookRotation(rp.nameTag.transform.position - Camera.main.transform.position);
        }
    }
}
