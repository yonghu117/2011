using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Observes a server-driven room change. No join or leave call is required.</summary>
    public sealed class RoomSwitchEvent
    {
        public string SwitchId { get; internal set; }
        public string SourceRoomId { get; internal set; }
        public string TargetRoomId { get; internal set; }
        public string CurrentRoomId { get; internal set; }
        public string ErrorCode { get; internal set; }
        public bool Committed { get; internal set; }
        public OnlineRoom Room { get; internal set; }
    }

    public sealed partial class OnlineSocket
    {
        public event Action<RoomSwitchEvent> RoomSwitchStarted;
        public event Action<RoomSwitchEvent> RoomSwitchCompleted;
        public event Action<RoomSwitchEvent> RoomSwitchFailed;
        private readonly ConcurrentDictionary<string, string> switchSources = new ConcurrentDictionary<string, string>();
        private readonly ConcurrentDictionary<string, string> switchTargets = new ConcurrentDictionary<string, string>();
        private readonly ConcurrentDictionary<string, byte> switchOperations = new ConcurrentDictionary<string, byte>();
        private readonly ConcurrentDictionary<string, byte> finishedSwitchOperations = new ConcurrentDictionary<string, byte>();
        private readonly ConcurrentQueue<string> finishedSwitchOrder = new ConcurrentQueue<string>();
        private CancellationTokenSource switchLifetime = new CancellationTokenSource();

        private void OfferRoomSwitch(JObject offer, string sourceRoomId)
        {
            var id = offer?.Value<string>("switch_id") ?? "";
            var source = offer?.Value<string>("source_room_id") ?? "";
            if (id.Length != 71 || !id.StartsWith("switch-", StringComparison.Ordinal) || source != sourceRoomId) return;
            if (finishedSwitchOperations.ContainsKey(id) || switchOperations.Count >= 64 || !switchOperations.TryAdd(id, 0)) return;
            switchSources[source] = id;
            _ = RunRoomSwitchAsync(id, switchLifetime.Token);
        }

        // 有界保留权威终态，迟到通知不重复派发观察事件或阻止来源房间恢复。
        private void RememberFinishedRoomSwitch(string id)
        {
            if (finishedSwitchOperations.TryAdd(id, 0)) finishedSwitchOrder.Enqueue(id);
            while (finishedSwitchOperations.Count > 64 && finishedSwitchOrder.TryDequeue(out var oldest))
                finishedSwitchOperations.TryRemove(oldest, out _);
        }

        private void ClearFinishedRoomSwitches()
        {
            finishedSwitchOperations.Clear();
            while (finishedSwitchOrder.TryDequeue(out _)) { }
        }

        private async Task RestoreRoomSwitchAsync()
        {
            if (closing) return;
            if (switchLifetime.IsCancellationRequested) switchLifetime = new CancellationTokenSource();
            try
            {
                var result = await RequestObjectAsync("room_switch_current", new JObject(), CancellationToken.None);
                if (result["switch"] is JObject current) {
                    var target=current.Value<string>("target_room_id");var source=current.Value<string>("source_room_id");
                    if (current.Value<string>("phase")=="completed" && target!=null && rooms.ContainsKey(target) && !rooms.ContainsKey(source)) return;
                    OfferRoomSwitch(current, source);
                }
            }
            catch { /* Older servers keep ordinary authentication available. */ }
        }

        private void SwitchNotice(string kind, JObject snapshot, bool committed, OnlineRoom room = null, string error = null)
        {
            if (kind != "started" && error != "ROOM_SWITCH_STATUS_UNKNOWN")
                RememberFinishedRoomSwitch(snapshot.Value<string>("switch_id"));
            var value = new RoomSwitchEvent { SwitchId = snapshot.Value<string>("switch_id"),
                SourceRoomId = snapshot.Value<string>("source_room_id"), TargetRoomId = snapshot.Value<string>("target_room_id"),
                CurrentRoomId = snapshot.Value<string>("current_room_id"), ErrorCode = error ?? snapshot.Value<string>("error_code"),
                Committed = committed, Room = room };
            Dispatch(() => { try {
                if (kind == "started") RoomSwitchStarted?.Invoke(value);
                else if (kind == "completed") RoomSwitchCompleted?.Invoke(value);
                else RoomSwitchFailed?.Invoke(value);
            } catch { /* Observer errors never change the server decision. */ } });
        }

        private void DetachSwitchRoom(string roomId)
        {
            if (string.IsNullOrEmpty(roomId)) return;
            if (rooms.TryRemove(roomId, out var entry)) { entry.Terminal = true; entry.Transport.Close("room_switch"); entry.Transport.Dispose(); }
            credentials.Remove(roomId);
            roomRttMillis.Remove(roomId);
            switchTargets.TryRemove(roomId, out _);
            switchSources.TryRemove(roomId, out _);
            ReleaseChatGroup(roomId);
            ReleaseHostRoom(roomId);
        }

        private async Task<OnlineRoom> PrepareSwitchRoomAsync(JObject snapshot, CancellationToken token)
        {
            var target = snapshot.Value<string>("target_room_id");
            switchTargets[target] = snapshot.Value<string>("switch_id");
            if (rooms.TryGetValue(target, out var current) && current.Room != null && current.InitialStateReceived && !current.SwitchDisconnected) return current.Room;
            var epoch = snapshot.Value<long?>("expected_presence_epoch") ?? 0;
            await IssueRoomCredentialAsync(target, snapshot.Value<long>("target_generation"), epoch, snapshot.Value<string>("switch_id") + "-" + epoch, token);
            token.ThrowIfCancellationRequested();
            // 完成通知前的目标断线也必须走替换连接，不能作为第二次普通入房。
            var room = await ConnectRoomWithFallbackAsync(target, current?.SwitchDisconnected == true, token);
            for (var n = 0; n < 200; n++)
            {
                token.ThrowIfCancellationRequested();
                if (!rooms.TryGetValue(target, out current) || current.Terminal || current.SwitchDisconnected) throw new OnlineException("ROOM_SWITCH_TARGET_UNAVAILABLE", "Target Room is unavailable");
                if (current.InitialStateReceived && !current.SwitchDisconnected) return room;
                await Task.Delay(50, token);
            }
            throw new OnlineException("ROOM_SWITCH_INITIAL_STATE_TIMEOUT", "Target Room initial state is unavailable");
        }

        private async Task RunRoomSwitchAsync(string id, CancellationToken token)
        {
            JObject snapshot = null;
            Task<OnlineRoom> preparation = null;
            var started = false;
            var committed = false;
            try
            {
                var deadline=DateTime.UtcNow.AddSeconds(180);
                for (var attempt = 0; attempt < 240 && DateTime.UtcNow<deadline; attempt++)
                {
                    token.ThrowIfCancellationRequested();
                    try
                    {
                        var next = await RequestObjectAsync("room_switch_state", new JObject { ["switch_id"] = id }, token);
                        token.ThrowIfCancellationRequested();
                        if (next.Value<string>("switch_id") != id) throw new OnlineException("ROOM_SWITCH_RESPONSE_INVALID", "Invalid room switch response");
                        snapshot = next;
                        var phase = next.Value<string>("phase");
                        var source = next.Value<string>("source_room_id");
                        var target = next.Value<string>("target_room_id");
                        committed |= phase == "committed" || phase == "activating" || phase == "completed" || phase == "failed_after_commit";
                        if (!started) { started = true; SwitchNotice("started", next, committed); }
                        if (phase == "cancelled" && !committed)
                        {
                            DetachSwitchRoom(target);
                            switchSources.TryRemove(source, out _);
                            if (rooms.TryGetValue(source, out var original) && original.SwitchDisconnected) HandleRoomDisconnected(source, original.Transport, "room_switch_cancelled");
                            SwitchNotice("failed", next, false);
                            return;
                        }
                        if (phase == "failed_after_commit")
                        {
                            DetachSwitchRoom(source); DetachSwitchRoom(target);
                            SwitchNotice("failed", next, true);
                            return;
                        }
                        if (preparation?.Status == TaskStatus.RanToCompletion && (!rooms.TryGetValue(target, out var connected) || connected.SwitchDisconnected)) preparation = null;
                        if (!string.IsNullOrEmpty(target) && phase != "preparing" && phase != "cancelling" && (preparation == null || preparation.IsFaulted))
                        {
                            if (preparation?.IsFaulted == true) _ = preparation.Exception;
                            preparation = PrepareSwitchRoomAsync(next, token);
                        }
                        if (phase == "completed" && preparation?.Status == TaskStatus.RanToCompletion)
                        {
                            DetachSwitchRoom(source);
                            switchTargets.TryRemove(target, out _);
                            SwitchNotice("completed", next, true, preparation.Result);
                            return;
                        }
                    }
                    catch (OperationCanceledException) when (token.IsCancellationRequested) { return; }
                    catch { /* A lost response does not prove cancellation. */ }
                    await Task.Delay(500, token);
                }
                if (snapshot != null) SwitchNotice("failed", snapshot, committed, error: "ROOM_SWITCH_STATUS_UNKNOWN");
            }
            catch (OperationCanceledException) { }
            finally { switchOperations.TryRemove(id, out _); }
        }
    }
}
