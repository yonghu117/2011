using System.Collections;
using System.Collections.Generic;
using Builda;
using Newtonsoft.Json.Linq;
using UnityEngine;
using UnityEngine.Networking;

namespace Jupiter2011
{
    public struct PlayerProfile
    {
        public string userId;
        public string nickname;
        public string avatarUrl;
        public int classId;
    }

    /// <summary>
    /// Client-side session state: own identity, cached avatars/profiles, the latest authoritative
    /// state snapshot, and the difficulty the player chose in the main menu.
    /// </summary>
    public sealed class GameSession : MonoBehaviour
    {
        public static GameSession Instance { get; private set; }

        public string MyUserId = "";
        public string MyNickname = "";
        public string MyAvatarUrl = "";
        public int LocalDifficulty = 1; // 0..3

        public GameStateSnapshot State { get; } = new GameStateSnapshot();
        public event System.Action OnStateChanged;

        readonly Dictionary<string, Texture2D> avatarCache = new();
        readonly Dictionary<string, PlayerProfile> profileCache = new();
        Texture2D myAvatar;
        public Texture2D MyAvatar => myAvatar;

        void Awake()
        {
            Instance = this;
            I18n.Init();
            BuildaSDK.RuntimeReady(_ => { });
        }

        void Start()
        {
            LoadMyIdentity();
        }

        void LoadMyIdentity()
        {
            BuildaSDK.Whoami(r =>
            {
                if (r.Ok && r.DataMap != null)
                {
                    // whoami data shape is { id, name, avatar } (id = the player roleId).
                    MyUserId = r.DataMap.TryGetValue("id", out var id0) ? id0 as string ?? "" : "";
                    if (string.IsNullOrEmpty(MyUserId))
                        MyUserId = r.DataMap.TryGetValue("roleId", out var rid) ? rid as string ?? "" : "";
                    if (string.IsNullOrEmpty(MyUserId))
                        MyUserId = r.DataMap.TryGetValue("userId", out var uid) ? uid as string ?? "" : "";
                    MyNickname = r.DataMap.TryGetValue("name", out var n) ? n as string ?? "" : "";
                    MyAvatarUrl = r.DataMap.TryGetValue("avatar", out var a) ? a as string ?? "" : "";
                }
                StartCoroutine(LoadAvatar(MyAvatarUrl, t => myAvatar = t));
            });
        }

        public void EnsureProfile(string userId)
        {
            if (string.IsNullOrEmpty(userId) || profileCache.ContainsKey(userId) || userId.StartsWith("bot:"))
                return;
            BuildaSDK.GetRoleInfo(new[] { userId }, r =>
            {
                if (r.Ok && r.DataMap != null)
                {
                    foreach (var kv in r.DataMap)
                    {
                        var map = kv.Value as Dictionary<string, object>;
                        if (map == null) continue;
                        string name = map.TryGetValue("userName", out var n) ? n as string ?? "" : "";
                        string img = map.TryGetValue("userImg", out var im) ? im as string ?? "" : "";
                        profileCache[kv.Key] = new PlayerProfile
                        {
                            userId = kv.Key,
                            nickname = name,
                            avatarUrl = img,
                            classId = -1,
                        };
                        if (!string.IsNullOrEmpty(img) && !avatarCache.ContainsKey(img))
                            StartCoroutine(LoadAvatar(img, null));
                    }
                }
            });
        }

        public PlayerProfile ProfileFor(string userId)
        {
            if (profileCache.TryGetValue(userId, out var p)) return p;
            if (userId == MyUserId)
                return new PlayerProfile { userId = userId, nickname = MyNickname, avatarUrl = MyAvatarUrl, classId = -1 };
            if (userId.StartsWith("bot:"))
                return new PlayerProfile { userId = userId, nickname = "AI", avatarUrl = "", classId = -1 };
            return new PlayerProfile { userId = userId, nickname = userId, avatarUrl = "", classId = -1 };
        }

        public Texture2D AvatarFor(string url)
        {
            if (string.IsNullOrEmpty(url)) return null;
            avatarCache.TryGetValue(url, out var t);
            return t;
        }

        IEnumerator LoadAvatar(string url, System.Action<Texture2D> onDone)
        {
            if (string.IsNullOrEmpty(url)) { onDone?.Invoke(null); yield break; }
            if (avatarCache.TryGetValue(url, out var cached)) { onDone?.Invoke(cached); yield break; }
            using (var req = UnityWebRequestTexture.GetTexture(url))
            {
                yield return req.SendWebRequest();
                if (req.result == UnityWebRequest.Result.Success)
                {
                    var tex = DownloadHandlerTexture.GetContent(req);
                    avatarCache[url] = tex;
                    onDone?.Invoke(tex);
                }
                else
                {
                    onDone?.Invoke(null);
                }
            }
        }

        public void ApplyState(JObject raw)
        {
            State.Set(raw);
            // Refresh profile caches for known human players.
            foreach (var kv in State.Players)
            {
                var p = kv.Value as JObject;
                if (p == null) continue;
                string kind = (string)p["occupantKind"] ?? "";
                if (kind == "human") EnsureProfile(kv.Key);
            }
            OnStateChanged?.Invoke();
        }
    }
}
