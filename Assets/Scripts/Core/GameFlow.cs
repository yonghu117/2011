using System.Collections.Generic;
using Newtonsoft.Json.Linq;
using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// Drives the client-side act state machine: receives Room messages, distributes authoritative
    /// state to the world/UI, and forwards local player intents back to the Room.
    /// </summary>
    public sealed class GameFlow : MonoBehaviour
    {
        public static GameFlow Instance { get; private set; }

        public int Phase { get; private set; } = JupiterConfig.PhaseLobby;
        public string MyUserId => GameSession.Instance.MyUserId;

        public UIRoot UI;
        public PlayerRegistry Players;
        public KeyRoster Keys;
        public StationBuilder Station;
        public MinigameController Minigames;
        public AudioManager Audio;

        ulong moveSeq, shootSeq, taskSeq, submitSeq, classSeq, skipSeq, switchSeq;
        float lastMoveSend;
        Vector3 lastMovePos;
        float moveSendInterval = 0.05f;

        void Awake() { Instance = this; }

        void Start()
        {
            if (OnlineManager.Instance != null)
                OnlineManager.Instance.OnRoomMessage += OnRoomMessage;
            GameSession.Instance.OnStateChanged += OnStateChanged;
        }

        void OnRoomMessage(RoomMessage msg)
        {
            switch (msg.OpCode)
            {
                case JupiterConfig.OpState:
                    GameSession.Instance.ApplyState(NetCodec.Decode(msg.Data));
                    break;
                case JupiterConfig.OpPhase:
                    Phase = (int)(NetCodec.Decode(msg.Data)["phase"] ?? 0);
                    OnPhaseChanged();
                    break;
                case JupiterConfig.OpHit:
                    HandleHit(NetCodec.Decode(msg.Data));
                    break;
                case JupiterConfig.OpKeySpawned:
                    Audio?.Play("key_spawn");
                    break;
                case JupiterConfig.OpKeyDied:
                    Keys?.OnKeyDied(NetCodec.Decode(msg.Data));
                    break;
                case JupiterConfig.OpSkipVote:
                    UI?.OnSkipVote(NetCodec.Decode(msg.Data));
                    break;
                case JupiterConfig.OpSkipResult:
                    UI?.OnSkipResult();
                    break;
                case JupiterConfig.OpTaskDone:
                    UI?.FlashObjective((int)(NetCodec.Decode(msg.Data)["taskId"] ?? 0));
                    Audio?.Play("task_done");
                    break;
                case JupiterConfig.OpMinigameResult:
                    Minigames?.OnResult(NetCodec.Decode(msg.Data));
                    break;
                case JupiterConfig.OpSettlement:
                    OnSettlement(NetCodec.Decode(msg.Data));
                    break;
                case JupiterConfig.OpClassTaken:
                    UI?.OnClassTaken(NetCodec.Decode(msg.Data));
                    break;
                case JupiterConfig.OpPlayerDown:
                    Audio?.Play("player_down");
                    break;
                case JupiterConfig.OpPlayerRevived:
                    Audio?.Play("revive");
                    break;
                case JupiterConfig.OpError:
                    UI?.ShowToast((string)(NetCodec.Decode(msg.Data)["code"] ?? ""));
                    break;
            }
        }

        void OnStateChanged()
        {
            var s = GameSession.Instance.State;
            int newPhase = s.Phase;
            if (newPhase != Phase)
            {
                Phase = newPhase;
                OnPhaseChanged();
            }
            Players?.Sync(s);
            Keys?.Sync(s);
            UI?.Refresh(s);

            if (s.Phase == JupiterConfig.PhaseEscape && !Minigames.Started && s.EscapeSeed != 0)
                Minigames.BeginEscape(s.EscapeSeed);
            else if (s.Phase != JupiterConfig.PhaseEscape && Minigames.Started)
                Minigames.Reset();
        }

        void OnPhaseChanged()
        {
            UI?.ShowPhase(Phase);
            Station?.SetPhase(Phase);
            Keys?.SetPhase(Phase);
            Audio?.OnPhase(Phase);
            if (Phase == JupiterConfig.PhaseBlackout) Audio?.Play("blackout");
            if (Phase == JupiterConfig.PhaseGuard) Audio?.Play("guard");
        }

        void HandleHit(JObject m)
        {
            Keys?.OnHit(m);
            UI?.OnHit(m);
        }

        void OnSettlement(JObject m)
        {
            bool success = (bool?)m["success"] ?? false;
            int difficulty = (int?)m["difficulty"] ?? 1;

            // Submit leaderboard scores at settlement (evacuations / kills / nightmare).
            if (success) Builda.BuildaSDK.RankSubmitScore("evacuations", 1, _ => { });
            if (success && difficulty == 3) Builda.BuildaSDK.RankSubmitScore("nightmare_clears", 1, _ => { });
            int kills = 0;
            var stats = m["stats"] as JObject;
            if (stats != null && stats[MyUserId] is JObject mine)
                kills = (int?)mine["kills"] ?? 0;
            Builda.BuildaSDK.RankSubmitScore("key_kills", kills, _ => { });

            UI?.ShowSettlement(m);
            Audio?.Play(success ? "victory" : "defeat");
        }

        // ── Intents from local player / UI ──
        public void SelectClass(int classId)
        {
            OnlineManager.Instance.SendReliable(JupiterConfig.OpSelectClass,
                new { classId, seq = ++classSeq });
        }
        public void VoteSkip(bool agree)
        {
            OnlineManager.Instance.SendReliable(JupiterConfig.OpVoteSkip,
                new { agree, seq = ++skipSeq });
        }
        public void SetDifficulty(int d)
        {
            OnlineManager.Instance.SendReliable(JupiterConfig.OpSetDifficulty,
                new { difficulty = d, seq = 0L });
        }
        public void TaskInteract(int taskId)
        {
            OnlineManager.Instance.SendReliable(JupiterConfig.OpTaskInteract,
                new { taskId, seq = ++taskSeq });
        }
        public void MinigameSubmit(int answer)
        {
            OnlineManager.Instance.SendReliable(JupiterConfig.OpMinigameSubmit,
                new { answer, seq = ++submitSeq });
        }
        public void Shoot(int keyId, int weapon)
        {
            OnlineManager.Instance.SendReliable(JupiterConfig.OpShoot,
                new { keyId, weapon, seq = ++shootSeq });
        }
        public void Revive(string targetId)
        {
            OnlineManager.Instance.SendReliable(JupiterConfig.OpRevive,
                new { targetId, seq = 0L });
        }
        public void MarkKey(int keyId)
        {
            OnlineManager.Instance.SendReliable(JupiterConfig.OpMarkKey, new { keyId });
        }
        public void SwitchWeapon(int slot, int weapon)
        {
            OnlineManager.Instance.SendReliable(JupiterConfig.OpSwitchWeapon,
                new { slot, weapon, seq = ++switchSeq });
        }

        public void SendMove(Vector3 pos, float rotY)
        {
            float t = Time.time;
            if (t - lastMoveSend < moveSendInterval) return;
            if ((pos - lastMovePos).sqrMagnitude < 0.001f && Mathf.Abs(rotY - lastRotY) < 0.5f) return;
            lastMoveSend = t;
            lastMovePos = pos;
            lastRotY = rotY;
            OnlineManager.Instance.SendUnreliable(JupiterConfig.OpMove,
                new { x = pos.x, z = pos.z, rotY, seq = ++moveSeq });
        }
        float lastRotY;
    }
}
