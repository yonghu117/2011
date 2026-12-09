using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Builda;
using Cysj.Online;
using Newtonsoft.Json.Linq;
using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// Owns the Builda Online client lifecycle: runtime token → Gateway connect → Pool join →
    /// wait-and-connect → Room handle, plus message dispatch and voluntary leave/close.
    /// Gameplay messages are forwarded to GameSession/GameFlow through callbacks.
    /// </summary>
    public sealed class OnlineManager : MonoBehaviour
    {
        public static OnlineManager Instance { get; private set; }

        public OnlineSocket Socket { get; private set; }
        public OnlineRoom Room { get; private set; }
        public bool Connected => Socket != null && Room != null;
        public string MyUserId { get; private set; } = "";

        public event Action<string> OnStatus;               // localized status line
        public event Action<RoomMessage> OnRoomMessage;     // gameplay + state messages
        public event Action<string, string> OnError;        // (stage, code)

        CancellationTokenSource cts;

        void Awake() { Instance = this; }

        public static bool IsLocalMockShell()
        {
#if UNITY_WEBGL && !UNITY_EDITOR
            try { return GetQueryParam("builda_mock_shell") == "1"; }
            catch { return false; }
#else
            return false;
#endif
        }

#if UNITY_WEBGL && !UNITY_EDITOR
        [DllImport("__Internal")] static extern string Jupiter_GetQueryParam(string name);
        static string GetQueryParam(string n) => Jupiter_GetQueryParam(n);
#else
        static string GetQueryParam(string n) => "";
#endif

        public async Task<bool> StartMatchmakingAsync()
        {
            cts = new CancellationTokenSource();
            OnStatus?.Invoke(I18n.L("connecting"));

            string token = await RequestTokenAsync();
            if (string.IsNullOrEmpty(token)) { OnError?.Invoke("auth", "NO_TOKEN"); return false; }

            string gameId = BuildaSDK.RuntimeGameId();
            if (string.IsNullOrEmpty(gameId)) gameId = "local-game";

            var cfg = new OnlineClientConfig
            {
                GatewayUrl = IsLocalMockShell() ? JupiterConfig.LocalMockGatewayUrl : JupiterConfig.ProductionGatewayUrl,
                GameId = gameId,
                DefaultQueueName = JupiterConfig.DefaultQueueName,
            };

            var client = new OnlineClient(cfg);
            Socket = client.CreateSocket();
            BindEvents(Socket);

            try
            {
                OnStatus?.Invoke(I18n.L("connecting"));
                await Socket.ConnectAsync(client.RestoreSession(token), cts.Token);
            }
            catch (Exception e)
            {
                OnError?.Invoke("connect", CodeOf(e));
                return false;
            }

            OnStatus?.Invoke(I18n.L("matching"));
            var admissionKey = Guid.NewGuid().ToString("N");
            try
            {
                var ticket = await Socket.JoinPoolAsync(JupiterConfig.MatchKey, new MatchJoinOptions
                {
                    AllowCreate = true,
                    IdempotencyKey = admissionKey,
                }, cts.Token);

                Room = await Socket.WaitAndConnectMatchedRoomAsync(
                    ticket,
                    idempotencyKey: admissionKey + "-connect",
                    cancellationToken: cts.Token);
            }
            catch (Exception e)
            {
                OnError?.Invoke("match", CodeOf(e));
                return false;
            }

            OnStatus?.Invoke(I18n.L("matched_fmt", 5));
            return true;
        }

        async Task<string> RequestTokenAsync()
        {
            var tcs = new TaskCompletionSource<string>();
            BuildaSDK.RequestToken(r =>
            {
                if (r.Ok && r.DataMap != null && r.DataMap.TryGetValue("token", out var t))
                    tcs.TrySetResult(t as string ?? "");
                else
                    tcs.TrySetResult("");
            });
            return await tcs.Task;
        }

        void BindEvents(OnlineSocket socket)
        {
            socket.GatewayReconnecting += n => OnStatus?.Invoke(I18n.L("connecting"));
            socket.GatewayReconnected += () => OnStatus?.Invoke(I18n.L("matching"));
            socket.ErrorReceived += e => OnError?.Invoke("gateway", e.Code);
            socket.RoomMessageReceived += msg => OnRoomMessage?.Invoke(msg);
            socket.RoomClosed += (roomId, reason) => OnError?.Invoke("room_closed", reason);
        }

        /// <summary>Voluntary, ordered exit: leave the Room, then close the Socket.</summary>
        public async Task<bool> ReturnToMenuAsync()
        {
            try
            {
                cts?.Cancel();
                if (Room != null)
                {
                    await Room.LeaveAsync();
                    Room = null;
                }
                if (Socket != null)
                {
                    await Socket.CloseAsync();
                    Socket.Dispose();
                    Socket = null;
                }
                return true;
            }
            catch (Exception e)
            {
                OnError?.Invoke("cleanup", CodeOf(e));
                return false;
            }
        }

        static string CodeOf(Exception e) => (e as OnlineException)?.Code ?? e.GetType().Name;

        public void SendReliable(int opCode, object payload) =>
            Room?.SendReliable(opCode, NetCodec.Encode(payload));
        public void SendUnreliable(int opCode, object payload) =>
            Room?.SendUnreliable(opCode, NetCodec.Encode(payload));

        void OnDestroy()
        {
            cts?.Cancel();
            Socket?.Dispose();
        }
    }
}
