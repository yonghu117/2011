// Builda SDK usage example: just attach to any scene object (demo only; take what you need for real integration).
// Full API: see Runtime/Builda.cs and .builda-agent/sdk/web/builda-sdk.d.ts.
using System.Collections.Generic;
using System.Text;
using UnityEngine;

namespace Builda.Examples
{
    public class BuildaExample : MonoBehaviour
    {
        // App foreground/background and the host's "Paused" panel are two orthogonal states; track both and decide together:
        // pause if either is paused, resume only when all have resumed. Do not pause/resume directly in each callback separately --
        // after "open pause panel -> lock screen -> unlock" the panel is still open, and the foreground event must not resume the game.
        bool _appVisible = true;          // Initially treated as foreground
        bool _pausePanelVisible = false;  // Initially treated as not shown

        void ApplyPause()
        {
            bool paused = !_appVisible || _pausePanelVisible;
            Time.timeScale = paused ? 0f : 1f;  // This pauses/resumes gameplay and timers together (the host handles BGM while the panel is open)
        }

        // Optional stored preview only; Online server actions decide rewards/deductions/payments/stealing.
        // Never overwrite saves or replay successful actions from a later stale read.
        public void RefreshPlayerDataPreview()
        {
            BuildaSDK.PlayerDataGetMany(new[] { "coins" }, r => Debug.Log("Player Data preview available=" + r.Ok));
            BuildaSDK.PlayerDataListKeys(r => Debug.Log("Player Data directory available=" + r.Ok));
        }

        void Start()
        {
            // ready must be the very first thing the game does (if the host does not receive it within 30 seconds of page load, it force-closes the game)
            BuildaSDK.RuntimeReady(r => Debug.Log("ready ok=" + r.Ok));
            Debug.Log("Builda SDK version: " + BuildaSDK.SdkVersion);
            Debug.Log("Builda language: " + BuildaSDK.RuntimeLanguage());
            // Host version detection: always use RuntimeAppVersionAtLeast; do not compare version strings yourself.
            // Real version numbers exist only since 1.84.0; older hosts and no host are both treated as 1.83.0 -> false.
            if (BuildaSDK.RuntimeAppVersionAtLeast("1.84.0")) Debug.Log("host supports 1.84.0 features");

            // Identity: the callback returns to the main thread after the JS Promise completes
            BuildaSDK.Whoami(result =>
            {
                if (!result.Ok)
                {
                    Debug.LogWarning("whoami failed: " + result.Error.Code + " " + result.Error.Message);
                    return;
                }
                var player = result.DataMap;
                Debug.Log("player id=" + player["id"] + " name=" + player["name"]);
            });

            // Private save: value is a byte stream; the SDK bridges it as base64 internally
            BuildaSDK.KvSet("save_slot1", Encoding.UTF8.GetBytes("{\"level\":3}"), setResult =>
            {
                if (!setResult.Ok)
                {
                    Debug.LogWarning("kv set failed: " + setResult.Error.Code);
                    return;
                }
                BuildaSDK.KvGet("save_slot1", getResult =>
                {
                    // A null data means the key does not exist; KvBytes restores the bytes
                    var bytes = BuildaSDK.KvBytes(getResult.Data);
                    Debug.Log("kv get: " + (bytes == null ? "<missing>" : Encoding.UTF8.GetString(bytes)));
                });
            });

            // Leaderboard (boards must first be declared in rankBoards of builda.publish.json)
            BuildaSDK.RankSubmitScore("weekly_score", 1200, r => Debug.Log("submit ok=" + r.Ok));

            // Safe area adaptation (notch/capsule)
            var safeArea = BuildaSDK.RuntimeSafeArea();
            Debug.Log("safeArea top=" + safeArea.Top + " bottom=" + safeArea.Bottom);

            // App backgrounded/foregrounded (main-thread callback) and host "Paused" panel shown/closed: only update the respective state;
            // whether to pause is decided jointly by ApplyPause (see the note at the top of the class)
            BuildaSDK.AppVisibilityChanged += (visible, source) =>
            {
                Debug.Log("app visibility: " + visible + " (" + source + ")");
                _appVisible = visible;
                ApplyPause();
            };
            BuildaSDK.PausePanelChanged += visible =>
            {
                Debug.Log("pause panel: " + visible);
                _pausePanelVisible = visible;
                ApplyPause();
            };
        }
    }
}
