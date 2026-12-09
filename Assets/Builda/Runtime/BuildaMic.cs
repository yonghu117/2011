// BuildaMic -- built-in microphone voice-control component (L2 template, docs/decisions/0012 §4.2), isomorphic to the Godot version
// addons/builda/mic/builda_mic.gd. The state machine/bridge (this file + BuildaMic.jslib) is owned by the SDK and
// fully overwritten by sdk install on upgrade; the analysis Worker (Assets/StreamingAssets/builda-mic/
// builda-mic-worker.js) is owned by the project: not overwritten on upgrade, the game developer may freely modify the algorithm (to restore the default: delete that directory and
// re-run builda sdk install).
//
// Usage (zero JS):
//   1. Attach this component to a persistent scene object (e.g. a DontDestroyOnLoad manager node).
//   2. Call StartMic() in any click callback -- it has a built-in two-gesture state machine (0012 §3.2: the permission result callback is not
//      a gesture context): the 1st click requests permission; when State becomes NeedsGesture, prompt the player to "tap once more";
//      the 2nd click actually starts capture. A failed interruption recovery also returns NeedsGesture, reusing the same prompt.
//   3. Read Volume / Pitch (or Features) every frame to drive gameplay; subscribe to StateChanged to update the prompt UI;
//      when State == Unavailable, show a clear blocking prompt (explain that a microphone is needed, guide retry or enabling it in system settings;
//      calling StartMic() again in this state re-requests permission); never black-screen/freeze; a no-mic alternative gameplay is optional,
//      not required.
//   4. Packaging: the Worker lives under Assets/StreamingAssets/; the Unity WebGL build copies it into the output as-is automatically,
//      no manual handling needed (builda dev can run the build directory directly).
//
// Data flow: PCM never crosses the C# bridge -- the in-page rAF pump (BuildaMic.jslib) transfers samples from Builda.mic.read() to
// the Worker; feature objects posted back by the Worker are merged into Features as-is; C# only pulls a few dozen
// bytes of feature JSON per frame synchronously. To change the algorithm/add features, only edit the worker file: fields in postMessage({...}) automatically appear in
// Features; this file does not need to change.
using System;
using System.Collections.Generic;
#if UNITY_WEBGL && !UNITY_EDITOR
using System.Runtime.InteropServices;
#endif
using UnityEngine;

namespace Builda
{
    public class BuildaMic : MonoBehaviour
    {
        public enum MicState
        {
            Idle,
            Requesting,
            NeedsGesture,
            Starting,
            Running,
            Interrupted,
            Unavailable,
        }

        // After an interruption the SDK rebuilds automatically; if still not recovered after this many seconds, return to NeedsGesture (prompt the player to tap to restart manually)
        public const float InterruptedGestureAfter = 5f;
        const string WorkerUrl = "StreamingAssets/builda-mic/builda-mic-worker.js";

        public MicState State { get; private set; } = MicState.Idle;
        public float Volume { get; private set; }
        public float Pitch { get; private set; }
        public Dictionary<string, object> Features { get; private set; } = new Dictionary<string, object>();
        public string LastError { get; private set; } = "";

        public event Action<MicState> StateChanged;

        bool _active;
        float _interruptedFor;

#if UNITY_WEBGL && !UNITY_EDITOR
        [DllImport("__Internal")] static extern void BuildaMicRequest();
        [DllImport("__Internal")] static extern void BuildaMicStart(string workerUrl);
        [DllImport("__Internal")] static extern void BuildaMicStop();
        [DllImport("__Internal")] static extern IntPtr BuildaMicStatus();
        [DllImport("__Internal")] static extern void BuildaFree(IntPtr ptr);
#endif

        // Must be called inside a user gesture callback (click/touch); dispatches the two gestures automatically based on current state.
        public void StartMic()
        {
#if UNITY_WEBGL && !UNITY_EDITOR
            _active = true;
            switch (State)
            {
                case MicState.Idle:
                case MicState.Unavailable:
                case MicState.Requesting:
                    // 1st gesture: only request permission (Unavailable allows retry -- the user may have just enabled the permission in system settings)
                    BuildaMicRequest();
                    SetState(MicState.Requesting);
                    break;
                case MicState.NeedsGesture:
                case MicState.Interrupted:
                    // 2nd gesture / manual restart after interruption: actually start capture (the SDK dedupes in-flight start, repeated calls are safe)
                    BuildaMicStart(WorkerUrl);
                    SetState(MicState.Starting);
                    break;
            }
#else
            SetState(MicState.Unavailable);
#endif
        }

        public void StopMic()
        {
            _active = false;
            Volume = 0f;
            Pitch = 0f;
            Features = new Dictionary<string, object>();
            LastError = "";
            _interruptedFor = 0f;
#if UNITY_WEBGL && !UNITY_EDITOR
            BuildaMicStop();
#endif
            SetState(MicState.Idle);
        }

        void Update()
        {
#if UNITY_WEBGL && !UNITY_EDITOR
            if (!_active)
            {
                return;
            }
            IntPtr ptr = BuildaMicStatus();
            string raw;
            try
            {
                raw = Marshal.PtrToStringUTF8(ptr);
            }
            finally
            {
                BuildaFree(ptr);
            }
            if (string.IsNullOrEmpty(raw))
            {
                return;
            }
            object parsed;
            try
            {
                parsed = BuildaJson.Deserialize(raw);
            }
            catch (FormatException)
            {
                return;
            }
            if (!(parsed is Dictionary<string, object> status))
            {
                return;
            }
            Features = status.TryGetValue("features", out var f) && f is Dictionary<string, object> map
                ? map
                : new Dictionary<string, object>();
            Volume = Num(Features, "volume");
            Pitch = Num(Features, "pitch");
            LastError = status.TryGetValue("error", out var e) ? e as string ?? "" : "";
            Advance(
                status.TryGetValue("phase", out var p) ? p as string ?? "" : "",
                status.TryGetValue("micState", out var m) ? m as string ?? "" : "",
                Time.unscaledDeltaTime);
#endif
        }

        void Advance(string phase, string micState, float delta)
        {
            switch (phase)
            {
                case "requesting":
                    SetState(MicState.Requesting);
                    break;
                case "granted":
                    // Permission granted, but we are not in a gesture context now (result was fetched by polling); must wait for the next click
                    SetState(MicState.NeedsGesture);
                    break;
                case "unavailable":
                    SetState(MicState.Unavailable);
                    break;
                case "start_failed":
                    // Start failure can be retried on the next gesture; for persistent failures the game decides how to degrade based on LastError
                    SetState(MicState.NeedsGesture);
                    break;
                case "starting":
                    SetState(MicState.Starting);
                    break;
                case "running":
                    if (micState == "interrupted")
                    {
                        _interruptedFor += delta;
                        SetState(_interruptedFor > InterruptedGestureAfter ? MicState.NeedsGesture : MicState.Interrupted);
                    }
                    else
                    {
                        _interruptedFor = 0f;
                        SetState(MicState.Running);
                    }
                    break;
            }
        }

        void SetState(MicState next)
        {
            if (State == next)
            {
                return;
            }
            State = next;
            StateChanged?.Invoke(next);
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
