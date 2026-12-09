// Builda SDK Unity C# wrapper layer (Unity 2021.3 LTS+, effective only for WebGL exports).
// The API surface maps one-to-one to the web core builda-sdk.d.ts; async APIs take callbacks (dispatched by requestId,
// mirroring the sdk_result signal in agent/sdk/godot/builda.gd), sync APIs return directly.
// Byte values (privateKV / mic.read) always cross the bridge as base64; the SDK converts them to byte[]/float[] internally.
// On non-WebGL platforms (Editor/PC/native mobile) every call returns an UNSUPPORTED failure; no exceptions are thrown.
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using AOT;

namespace Builda
{
    public class BuildaError
    {
        public string Code = "";
        public string Message = "";
    }

    // Generic result (aligned with d.ts BuildaResult): when Ok=true, Data is valid (Dictionary<string,object> /
    // List<object> / string / double / bool / null); when Ok=false, Error is valid.
    public class BuildaResult
    {
        public bool Ok;
        public object Data;
        public BuildaError Error;
        public string RawJson = "";

        public Dictionary<string, object> DataMap => Data as Dictionary<string, object>;

        public static BuildaResult Fail(string code, string message)
        {
            return new BuildaResult { Ok = false, Error = new BuildaError { Code = code, Message = message } };
        }

        public static BuildaResult Unsupported()
        {
            return Fail("UNSUPPORTED", "Builda SDK requires WebGL build.");
        }

        public static BuildaResult Parse(string json)
        {
            object parsed;
            try
            {
                parsed = BuildaJson.Deserialize(json);
            }
            catch (Exception e)
            {
                return Fail("BAD_RESULT", "Invalid Builda SDK result: " + e.Message);
            }
            if (!(parsed is Dictionary<string, object> map) || !(map.TryGetValue("ok", out var ok) && ok is bool okFlag))
            {
                return Fail("BAD_RESULT", "Invalid Builda SDK result.");
            }
            var result = new BuildaResult { Ok = okFlag, RawJson = json };
            if (okFlag)
            {
                map.TryGetValue("data", out result.Data);
                return result;
            }
            result.Error = new BuildaError();
            if (map.TryGetValue("error", out var err) && err is Dictionary<string, object> errMap)
            {
                result.Error.Code = errMap.TryGetValue("code", out var c) ? c as string ?? "" : "";
                result.Error.Message = errMap.TryGetValue("message", out var m) ? m as string ?? "" : "";
            }
            return result;
        }
    }

    [Serializable]
    public struct BuildaSafeArea
    {
        public float Top, Right, Bottom, Left;
    }

    [Serializable]
    public struct BuildaCapsuleMenuRect
    {
        public float Top, Right, Width, Height;
    }

    // mic.read sync result: when Ok=false, Error is valid; State is "running" | "interrupted".
    public class BuildaMicRead
    {
        public bool Ok;
        public BuildaError Error;
        public float[] Samples = Array.Empty<float>();
        public int SampleRate;
        public int Dropped;
        public string State = "";
    }

    public static class BuildaSDK
    {
        public const string SdkVersion = "0.38.1";

#if UNITY_WEBGL && !UNITY_EDITOR
        delegate void ResultDelegate(int requestId, IntPtr jsonPtr);

        [DllImport("__Internal")] static extern void BuildaInit(ResultDelegate callback);
        [DllImport("__Internal")] static extern void BuildaCall(string path, string argsJson, int requestId);
        [DllImport("__Internal")] static extern IntPtr BuildaCallSync(string path, string argsJson);
        [DllImport("__Internal")] static extern void BuildaFree(IntPtr ptr);
        delegate void EventDelegate(IntPtr namePtr, IntPtr jsonPtr);
        [DllImport("__Internal")] static extern void BuildaEventsInit(EventDelegate callback);
        [DllImport("__Internal")] static extern int BuildaEventsOn(string name);
        [DllImport("__Internal")] static extern void BuildaEventsOff(string name);

        // Static references keep delegates from being GC'd (IL2CPP function pointer lifetime)
        static readonly ResultDelegate CallbackRef = OnJsResult;
        static readonly EventDelegate EventCallbackRef = OnJsEvent;

        [MonoPInvokeCallback(typeof(EventDelegate))]
        static void OnJsEvent(IntPtr namePtr, IntPtr jsonPtr)
        {
            string name = Marshal.PtrToStringUTF8(namePtr);
            string json = Marshal.PtrToStringUTF8(jsonPtr);
            DispatchEvent(name, json);
        }

        [MonoPInvokeCallback(typeof(ResultDelegate))]
        static void OnJsResult(int requestId, IntPtr jsonPtr)
        {
            string json = Marshal.PtrToStringUTF8(jsonPtr);
            Action<BuildaResult> callback;
            if (!Pending.TryGetValue(requestId, out callback))
            {
                return;
            }
            Pending.Remove(requestId);
            callback?.Invoke(BuildaResult.Parse(json));
        }
#endif

        static readonly Dictionary<int, Action<BuildaResult>> Pending = new Dictionary<int, Action<BuildaResult>>();
        static int _nextRequestId = 1;
        static bool _initialized;

        // ---- Generic call core (path is a dot-separated path under window.Builda) ----

        public static int Call(string path, object[] args, Action<BuildaResult> callback)
        {
#if UNITY_WEBGL && !UNITY_EDITOR
            EnsureInit();
            int requestId = _nextRequestId++;
            if (callback != null)
            {
                Pending[requestId] = callback;
            }
            BuildaCall(path, BuildaJson.Serialize(args ?? Array.Empty<object>()), requestId);
            return requestId;
#else
            callback?.Invoke(BuildaResult.Unsupported());
            return -1;
#endif
        }

        public static BuildaResult CallSync(string path, object[] args)
        {
#if UNITY_WEBGL && !UNITY_EDITOR
            EnsureInit();
            IntPtr ptr = BuildaCallSync(path, BuildaJson.Serialize(args ?? Array.Empty<object>()));
            try
            {
                return BuildaResult.Parse(Marshal.PtrToStringUTF8(ptr));
            }
            finally
            {
                BuildaFree(ptr);
            }
#else
            return BuildaResult.Unsupported();
#endif
        }

        static void EnsureInit()
        {
#if UNITY_WEBGL && !UNITY_EDITOR
            if (_initialized)
            {
                return;
            }
            _initialized = true;
            BuildaInit(CallbackRef);
            BuildaEventsInit(EventCallbackRef);
#endif
        }

        // ---- events: subscription callbacks (aligned with Builda.events.on/off; Godot side: sdk_event / app_visibility_changed) ----
        // payload is the Dictionary decoded from the event object (empty dictionary when there is no payload). Callbacks return
        // synchronously to the Unity main thread during JS event dispatch. Repeated On with the same handler registers once; Off without a handler clears all subscriptions for that event.
        // On non-WebGL platforms On/Off are silent no-ops (no exceptions thrown).

        public delegate void BuildaEventHandler(Dictionary<string, object> payload);

        static readonly Dictionary<string, List<BuildaEventHandler>> EventHandlers = new Dictionary<string, List<BuildaEventHandler>>();

        public static void EventsOn(string name, BuildaEventHandler handler)
        {
            if (string.IsNullOrEmpty(name) || handler == null)
            {
                return;
            }
            if (!EventHandlers.TryGetValue(name, out var list))
            {
                list = new List<BuildaEventHandler>();
                EventHandlers[name] = list;
            }
            if (!list.Contains(handler))
            {
                list.Add(handler);
            }
#if UNITY_WEBGL && !UNITY_EDITOR
            EnsureInit();
            BuildaEventsOn(name);
#endif
        }

        public static void EventsOff(string name, BuildaEventHandler handler = null)
        {
            if (string.IsNullOrEmpty(name) || !EventHandlers.TryGetValue(name, out var list))
            {
                return;
            }
            if (handler == null)
            {
                list.Clear();
            }
            else
            {
                list.Remove(handler);
            }
            if (list.Count == 0)
            {
                EventHandlers.Remove(name);
#if UNITY_WEBGL && !UNITY_EDITOR
                BuildaEventsOff(name);
#endif
            }
        }

        // appVisibility convenience event: visible=false means the App is minimized/backgrounded/screen-locked (pause gameplay/timers/BGM);
        // true means back to foreground (resume); source is "host" (pushed by the host, precise) or "browser" (WebView fallback).
        // Fires only on state changes (SDK dedupes); the current state is not replayed on subscribe (initially treated as foreground).
        static Action<bool, string> _appVisibilityChanged;
        static readonly BuildaEventHandler AppVisibilityBridge = payload =>
        {
            var visible = true;
            if (payload != null && payload.TryGetValue("visible", out var v) && v is bool b)
            {
                visible = b;
            }
            var source = payload != null && payload.TryGetValue("source", out var s) ? s as string ?? "" : "";
            _appVisibilityChanged?.Invoke(visible, source);
        };

        public static event Action<bool, string> AppVisibilityChanged
        {
            add
            {
                _appVisibilityChanged += value;
                EventsOn("appVisibility", AppVisibilityBridge);
            }
            remove
            {
                _appVisibilityChanged -= value;
                if (_appVisibilityChanged == null)
                {
                    EventsOff("appVisibility", AppVisibilityBridge);
                }
            }
        }

        // pausePanel convenience event: the host's "Paused" panel (the same panel shown by capsule ✕ / RuntimeQuit) shown -> true /
        // closed without quitting -> false; an actual quit does not fire. visible=true: pause gameplay and timers (the host handles BGM itself). Orthogonal to
        // AppVisibilityChanged: pause if either is paused, resume only when all have resumed. Fires only on state changes.
        static Action<bool> _pausePanelChanged;
        static readonly BuildaEventHandler PausePanelBridge = payload =>
        {
            var visible = false;
            if (payload != null && payload.TryGetValue("visible", out var v) && v is bool b)
            {
                visible = b;
            }
            _pausePanelChanged?.Invoke(visible);
        };

        public static event Action<bool> PausePanelChanged
        {
            add
            {
                _pausePanelChanged += value;
                EventsOn("pausePanel", PausePanelBridge);
            }
            remove
            {
                _pausePanelChanged -= value;
                if (_pausePanelChanged == null)
                {
                    EventsOff("pausePanel", PausePanelBridge);
                }
            }
        }

        static void DispatchEvent(string name, string json)
        {
            if (string.IsNullOrEmpty(name) || !EventHandlers.TryGetValue(name, out var list) || list.Count == 0)
            {
                return;
            }
            Dictionary<string, object> payload = null;
            try
            {
                payload = BuildaJson.Deserialize(json) as Dictionary<string, object>;
            }
            catch (Exception)
            {
            }
            payload = payload ?? new Dictionary<string, object>();
            foreach (var handler in list.ToArray())
            {
                try
                {
                    handler(payload);
                }
                catch (Exception e)
                {
                    UnityEngine.Debug.LogException(e);
                }
            }
        }

        // Developer logs / behavior tracking. Requires Builda App v1.87.2 or later (v1.87.2 included).
        // Older Apps resolve UNSUPPORTED_CMD (no upgrade prompt). Local queue acceptance; not a durable delivery receipt.
        public static int LogEvent(string name, string message, Dictionary<string, object> attributes, string level, Action<BuildaResult> callback)
        {
            return Call("logEvent", new object[] { name, message, attributes, level }, callback);
        }
        public static int TrackEvent(string name, Dictionary<string, object> attributes, Action<BuildaResult> callback)
        {
            return Call("trackEvent", new object[] { name, attributes }, callback);
        }

        // ---- Identity ----

        public static int Whoami(Action<BuildaResult> callback)
        {
            return Call("whoami", null, callback);
        }

        // Exchange a game-scoped short-lived token from the host (data = {token, expiresAt}, expiresAt in Unix seconds).
        // Keep the token in memory only: never write it to privateKV, local files, URLs or saves; the Runtime SDK refreshes lazily near expiry.
        public static int RequestToken(Action<BuildaResult> callback)
        {
            return Call("requestToken", null, callback);
        }

        // Get the server's current Unix time in milliseconds (data = {serverTimeMs}).
        public static int GetServerTime(Action<BuildaResult> callback)
        {
            return Call("getServerTime", null, callback);
        }

        // Batch-query public profiles of Builda player roles. Data is a roleId -> {userName,userImg} map;
        // a roleId missing from the map means it was not found this time. The SDK aggregates with a fixed 50ms window, at most 32 per call.
        public static int GetRoleInfo(string[] roleIds, Action<BuildaResult> callback)
        {
            return Call("getRoleInfo", new object[] { roleIds ?? Array.Empty<string>() }, callback);
        }

        // Reads a dynamic config table by name; the result's data is the table. A table is fetched
        // on its first read and rechecked at most once a minute. A failure is not an empty table.
        // Each read copies the whole table across the bridge and answers on a later frame:
        // read when a scene starts and keep the result; never read every frame.
        public static int ConfigRead(string table, Action<BuildaResult> callback)
        {
            return Call("config.read", new object[] { table }, callback);
        }

        // A non-authoritative observation of the player's own stored Player Data; may not include unsynced operations; revision/source do not prove it is latest.
        // Rewards/deductions/crop-stealing/payments are decided by Online game server actions; do not overwrite the whole save; later stale reads must not overturn
        // official action results or trigger replays. A failure is not an empty save/zero balance. privateKV is separate storage.
        // int64/revision stay as string, bytes are base64, schemaVersion is a uint32 number/null.
        public static int PlayerDataGetMany(string[] keys, Action<BuildaResult> callback)
        {
            return Call("playerData.getMany", new object[] { keys }, callback);
        }

        // The directory is the keys of DataMap["meta"], values are {}; likewise a possibly stale, non-authoritative observation.
        // revision/source do not prove it is latest; do not use it to decide rewards/deductions/crop-stealing/payments, overwrite saves, or replay server actions.
        public static int PlayerDataListKeys(Action<BuildaResult> callback)
        {
            return Call("playerData.listKeys", null, callback);
        }

        // ---- runtime ----

        // Game liveness handshake: must be called at the very start of the game (first thing in the first scene's Start(); do not wait for asset loading),
        // and make sure every startup path reaches it -- if the host does not receive ready within 30 seconds of page load, it force-closes the game.
        public static int RuntimeReady(Action<BuildaResult> callback)
        {
            return Call("runtime.ready", null, callback);
        }

        public static int RuntimeQuit(Action<BuildaResult> callback)
        {
            return Call("runtime.quit", null, callback);
        }

        // Keep-screen-on switch: true prevents the system from auto-dimming the screen, false restores the system timeout.
        // **Minimum host version App 1.84.0**; older hosts return UNSUPPORTED_CMD, just degrade as unsupported. In the callback Data,
        // enabled is the **actually effective state** (false when the host lacks the capability / the system refuses).
        // Scoped to the current game session only: the host resets it when leaving the game page; the game does not need to turn it off in OnDestroy.
        public static int RuntimeSetKeepScreenOn(bool enabled, Action<BuildaResult> callback = null)
        {
            return Call("runtime.setKeepScreenOn", new object[] { enabled }, callback);
        }

        public static string RuntimeGameId()
        {
            var r = CallSync("runtime.gameId", null);
            return r.Ok ? r.Data as string ?? "" : "";
        }

        public static string RuntimeBundleVersion()
        {
            var r = CallSync("runtime.bundleVersion", null);
            return r.Ok ? r.Data as string ?? "" : "";
        }

        // Current language (bare BCP 47 language code, e.g. "en", "zh"; the only exception is Spanish "es-419"). Read fresh on every call;
        // falls back to "en" on non-WebGL or on read errors. Suggested matching: exact -> language prefix (es-419 -> es) -> game default language.
        public static string RuntimeLanguage()
        {
            var r = CallSync("runtime.language", null);
            var lang = r.Ok ? (r.Data as string ?? "").Trim() : "";
            return lang.Length > 0 ? lang : "en";
        }

        // Fallback value for the host Builda App version: `_appVersion` is injected since App 1.84.0; if it cannot be read the host is older,
        // so we uniformly report the last version that does not provide it; thus "old host" and "no host" (non-WebGL / Editor) need not be distinguished.
        public const string AppVersionFallback = "1.83.0";

        // Version of the host Builda App (e.g. "1.84.0"). Read fresh on every call; falls back to
        // AppVersionFallback on non-WebGL or on read errors. For feature detection use RuntimeAppVersionAtLeast; do not compare strings directly.
        public static string RuntimeAppVersion()
        {
            var r = CallSync("runtime.appVersion", null);
            var v = r.Ok ? (r.Data as string ?? "").Trim() : "";
            return v.Length > 0 ? v : AppVersionFallback;
        }

        // Whether the host version is >= target (e.g. "1.84.0") -- use this method for new-capability feature detection; do not take
        // RuntimeAppVersion() and compare strings yourself (in string order "1.9.0" > "1.10.0", which is wrong).
        // On WebGL it delegates directly to the SDK core's appVersionAtLeast, guaranteeing identical results to HTML5/Godot;
        // on non-WebGL (Editor) there is no host and the version is always the fallback value; compare locally once with the same rules.
        // Other relations are composed from it: less-than is !AtLeast(x), a range is AtLeast(a) && !AtLeast(b).
        public static bool RuntimeAppVersionAtLeast(string target)
        {
            var want = (target ?? "").Trim();
            var r = CallSync("runtime.appVersionAtLeast", new object[] { want });
            if (r.Ok && r.Data is bool ok) return ok;
            return VersionAtLeast(RuntimeAppVersion(), want);
        }

        // Compare numerically segment by segment (missing segments count as 0). Only used on the non-WebGL / SDK-not-loaded fallback path;
        // when a host is present, the SDK core's implementation is authoritative.
        static bool VersionAtLeast(string cur, string target)
        {
            var a = (cur ?? "").Split('.');
            var b = (target ?? "").Split('.');
            var n = a.Length > b.Length ? a.Length : b.Length;
            for (var i = 0; i < n; i++)
            {
                int x = 0, y = 0;
                if (i < a.Length) int.TryParse(a[i], out x);
                if (i < b.Length) int.TryParse(b[i], out y);
                if (x != y) return x > y;
            }
            return true;
        }

        // On failure (non-WebGL / SDK not loaded) returns all zeros.
        public static BuildaSafeArea RuntimeSafeArea()
        {
            var r = CallSync("runtime.safeArea", null);
            var map = r.Ok ? r.DataMap : null;
            return new BuildaSafeArea
            {
                Top = Num(map, "top"), Right = Num(map, "right"),
                Bottom = Num(map, "bottom"), Left = Num(map, "left"),
            };
        }

        public static BuildaCapsuleMenuRect RuntimeCapsuleMenuRect()
        {
            var r = CallSync("runtime.capsuleMenuRect", null);
            var map = r.Ok ? r.DataMap : null;
            return new BuildaCapsuleMenuRect
            {
                Top = Num(map, "top"), Right = Num(map, "right"),
                Width = Num(map, "width"), Height = Num(map, "height"),
            };
        }

        // ---- assets (assets.zip: audio/** host audio + res/** large resources the game loads itself; rules in the skill docs) ----
        // For res/**, get the URL via AssetsUrl/AssetsBaseUrl and load it yourself (UnityWebRequest / Addressables
        // RemoteLoadPath / glTFast); never hard-code CDN URLs -- assetsBaseUrl changes on every re-upload.

        public static string AssetsBaseUrl()
        {
            var r = CallSync("assets.baseUrl", null);
            return r.Ok ? r.Data as string ?? "" : "";
        }

        public static string AssetsUrl(string path)
        {
            var r = CallSync("assets.url", new object[] { path });
            return r.Ok ? r.Data as string ?? "" : "";
        }

        // ---- audio ----

        public static int AudioPlayBGM(string path, bool loop = true, float volume = 1f, Action<BuildaResult> callback = null)
        {
            return Call("audio.playBGM", new object[] { path, new Dictionary<string, object> { { "loop", loop }, { "volume", volume } } }, callback);
        }

        public static int AudioStopBGM(Action<BuildaResult> callback = null)
        {
            return Call("audio.stopBGM", null, callback);
        }

        public static int AudioPlaySFX(string path, string sessionId = "", float volume = 1f, Action<BuildaResult> callback = null)
        {
            return Call("audio.playSFX", new object[] { path, new Dictionary<string, object> { { "sessionId", sessionId }, { "volume", volume } } }, callback);
        }

        public static int AudioSetMuted(bool muted, string group = "bgm", Action<BuildaResult> callback = null)
        {
            return Call("audio.setMuted", new object[] { muted, group }, callback);
        }

        public static int AudioVibrate(int level = 2, Action<BuildaResult> callback = null)
        {
            return Call("audio.vibrate", new object[] { level }, callback);
        }

        // ---- mic (docs/decisions/0012, basic passthrough only) ----
        // The standard flow is **two gestures**: in the 1st click callback call AudioRequestMicrophone() to request permission
        // (data.available == false means the user denied or there is no mic; show a blocking prompt and allow retry) -> the permission result
        // callback is **not in a gesture context; do not call MicStart() directly** (the AudioContext would be blocked by the autoplay policy and
        // cannot recover); stop at a "tap once more" prompt -> in the 2nd click callback call MicStart() -> every frame
        // call MicRead() to pull PCM synchronously -> call MicStop() when done. Put heavy DSP in a Web Worker; do not hog the main thread.
        // PCM may only be analyzed locally in real time; never retain or upload recordings — violations are treated as review incidents.

        public static int AudioRequestMicrophone(Action<BuildaResult> callback)
        {
            return Call("audio.requestMicrophone", null, callback);
        }

        // Pass 0 for sampleRate to follow the AudioContext default (the actual value is data.sampleRate in the callback)
        public static int MicStart(int sampleRate = 0, int bufferMs = 1000, Action<BuildaResult> callback = null)
        {
            var opts = new Dictionary<string, object> { { "bufferMs", bufferMs } };
            if (sampleRate > 0)
            {
                opts["sampleRate"] = sampleRate;
            }
            return Call("mic.start", new object[] { opts }, callback);
        }

        // Synchronously pull new PCM samples since the last read (call once per frame). Pass 0 for maxSamples to get all unread.
        // Dropped > 0 means pulling too slowly and the ring buffer overwrote samples; if State stays "interrupted", prompt the player to tap and then
        // call MicStart() again (idempotent, re-entrant).
        public static BuildaMicRead MicRead(int maxSamples = 0)
        {
            var opts = new Dictionary<string, object> { { "encoding", "base64" } };
            if (maxSamples > 0)
            {
                opts["maxSamples"] = maxSamples;
            }
            var r = CallSync("mic.read", new object[] { opts });
            if (!r.Ok)
            {
                return new BuildaMicRead { Ok = false, Error = r.Error };
            }
            var map = r.DataMap;
            return new BuildaMicRead
            {
                Ok = true,
                Samples = MicSamples(map != null && map.TryGetValue("samples", out var s) ? s : null),
                SampleRate = (int)Num(map, "sampleRate"),
                Dropped = (int)Num(map, "dropped"),
                State = map != null && map.TryGetValue("state", out var st) ? st as string ?? "" : "",
            };
        }

        public static int MicStop(Action<BuildaResult> callback = null)
        {
            return Call("mic.stop", null, callback);
        }

        // ---- pay / ad / input ----

        // legacy IAP: auto-confirms fulfillment after payment; orders whose fulfillment failed cannot be recovered. New games use Iap*.
        public static int PayShowPanel(string saleId, Action<BuildaResult> callback)
        {
            return Call("pay.showPayPanel", new object[] { saleId }, callback);
        }

        // In-app purchase without auto-claim: data = {success, orderId}; success only means paid, the
        // order stays Paid. grantBy=client: grant idempotently by orderId, then IapClaim.
        // grantBy=room: hand orderId to Room doOrder; do not claim on the client.
        public static int IapShowPayPanel(string saleId, Action<BuildaResult> callback)
        {
            return Call("iap.showPayPanel", new object[] { saleId }, callback);
        }

        // grantBy ("client" | "room"): declare the grant path this purchase is coded for; the host sends
        // it with the order for diagnostics. It does not override the frozen configuration or guarantee
        // rejection on mismatch. Route fulfillment using the returned order grantBy.
        public static int IapShowPayPanel(string saleId, string grantBy, Action<BuildaResult> callback)
        {
            return Call("iap.showPayPanel", new object[] { saleId, new Dictionary<string, object> { { "grantBy", grantBy } } }, callback);
        }

        // Paid→Delivered, idempotent (replays succeed). Only for grantBy=client orders already granted.
        // data = {orderId, status}.
        public static int IapClaim(string orderId, Action<BuildaResult> callback)
        {
            return Call("iap.claim", new object[] { orderId }, callback);
        }

        // Undelivered order ids only. data = {orderIds: string[]}. No payId/grantBy.
        // Do not infer grantBy from the current catalog; if unknown, do not grant on the client.
        public static int IapGetPendingOrderIds(Action<BuildaResult> callback)
        {
            return Call("iap.getPendingOrderIds", null, callback);
        }

        // posId is a game-defined ad placement tracking label (any name, e.g. "revive"), only used to distinguish ad trigger points;
        // it is not a platform-assigned ad unit ID; no application needed and no need to declare it in the manifest.
        public static int AdShowReward(string posId, Action<BuildaResult> callback)
        {
            return Call("ad.showRewardAd", new object[] { posId }, callback);
        }

        // Open the platform input panel. Result data = {confirmed, text}: on confirm, text is the final text (the platform has
        // already done review/truncation); on cancel, confirmed=false, text="". Calling again while the panel is open returns BUSY.
        public static int InputShowPanel(string placeholder = "", string defaultValue = "", int maxLength = 64, Action<BuildaResult> callback = null)
        {
            return Call("input.showInputPanel", new object[]
            {
                new Dictionary<string, object> { { "placeholder", placeholder }, { "defaultValue", defaultValue }, { "maxLength", maxLength } },
            }, callback);
        }

        // ---- rank (boards must first be declared in rankBoards of builda.publish.json and published) ----

        public static int RankSubmitScore(string rankId, long score, Action<BuildaResult> callback = null)
        {
            return Call("rank.submitScore", new object[] { rankId, score }, callback);
        }

        // Result data = {rankId, list: [{rank, score, player}], self: {rank, score}|null}
        public static int RankGetList(string rankId, int limit = 50, Action<BuildaResult> callback = null)
        {
            return Call("rank.getRankList", new object[] { rankId, new Dictionary<string, object> { { "limit", limit } } }, callback);
        }

        // ---- privateKV: private save (current game x current player); value is a byte stream, always base64 across the bridge.
        // Limits: single value ≤ 32KB, ≤ 32 keys per batch, ≤ 100 live keys per player per game; no aggregate byte quota.
        // The SDK does not split batches automatically; more than 32 keys returns BATCH_TOO_LARGE.
        // A null data from get means the key does not exist (empty bytes are a valid value); use KvBytes() to restore byte[]. ----

        public static int KvGet(string key, Action<BuildaResult> callback)
        {
            return Call("privateKV.get", new object[] { key, Base64Opts() }, callback);
        }

        public static int KvSet(string key, byte[] value, Action<BuildaResult> callback = null)
        {
            return Call("privateKV.set", new object[] { key, Convert.ToBase64String(value ?? Array.Empty<byte>()), Base64Opts() }, callback);
        }

        public static int KvRemove(string key, Action<BuildaResult> callback = null)
        {
            return Call("privateKV.remove", new object[] { key }, callback);
        }

        public static int KvGetMany(IEnumerable<string> keys, Action<BuildaResult> callback)
        {
            return Call("privateKV.getMany", new object[] { new List<object>(keys ?? Array.Empty<string>()), Base64Opts() }, callback);
        }

        // Whole batch is validated; any violation rejects the whole batch, no partial writes
        public static int KvSetMany(IDictionary<string, byte[]> entries, Action<BuildaResult> callback = null)
        {
            var encoded = new Dictionary<string, object>();
            if (entries != null)
            {
                foreach (var e in entries)
                {
                    encoded[e.Key] = Convert.ToBase64String(e.Value ?? Array.Empty<byte>());
                }
            }
            return Call("privateKV.setMany", new object[] { encoded, Base64Opts() }, callback);
        }

        public static int KvRemoveMany(IEnumerable<string> keys, Action<BuildaResult> callback = null)
        {
            return Call("privateKV.removeMany", new object[] { new List<object>(keys ?? Array.Empty<string>()) }, callback);
        }

        // ---- Byte utilities (aligned with private_kv_bytes / mic_samples in builda.gd) ----

        // Restore the base64 value in KvGet/KvGetMany results to byte[]; null (key does not exist) returns null.
        public static byte[] KvBytes(object value)
        {
            if (!(value is string s))
            {
                return null;
            }
            try
            {
                return Convert.FromBase64String(s);
            }
            catch (FormatException)
            {
                return null;
            }
        }

        // Restore a base64 float32 little-endian sample stream to float[]
        public static float[] MicSamples(object value)
        {
            var bytes = KvBytes(value);
            if (bytes == null || bytes.Length < 4)
            {
                return Array.Empty<float>();
            }
            var samples = new float[bytes.Length / 4];
            Buffer.BlockCopy(bytes, 0, samples, 0, samples.Length * 4);
            return samples;
        }

        static Dictionary<string, object> Base64Opts()
        {
            return new Dictionary<string, object> { { "encoding", "base64" } };
        }

        static float Num(Dictionary<string, object> map, string key)
        {
            if (map != null && map.TryGetValue(key, out var v) && v is double d)
            {
                return (float)d;
            }
            return 0f;
        }
    }
}
