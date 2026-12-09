using System;
using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// Shared static data and message protocol constants. The op codes and JSON field names
    /// mirror server/rooms/jupiter-2011/src/lib.rs exactly.
    /// </summary>
    public static class JupiterConfig
    {
        public const string MatchKey = "jupiter-2011";
        public const string ProductionGatewayUrl = "wss://builda-online.poni.fun/ws";
        public const string LocalMockGatewayUrl = "ws://127.0.0.1:7350/ws";
        public const string DefaultQueueName = "default";

        // ── Client → Room op codes (int; Room sees the same value as a string message type) ──
        public const int OpSelectClass = 2;
        public const int OpVoteSkip = 3;
        public const int OpSetDifficulty = 4;
        public const int OpTaskInteract = 5;
        public const int OpMinigameSubmit = 6;
        public const int OpShoot = 7;
        public const int OpMove = 8;
        public const int OpRevive = 9;
        public const int OpMarkKey = 10;
        public const int OpSwitchWeapon = 11;

        // ── Room → Client op codes ──
        public const int OpGameStarted = 101;
        public const int OpPhase = 102;
        public const int OpHit = 103;
        public const int OpKeySpawned = 104;
        public const int OpKeyDied = 105;
        public const int OpSkipVote = 106;
        public const int OpSkipResult = 107;
        public const int OpTaskDone = 108;
        public const int OpMinigameResult = 109;
        public const int OpSettlement = 110;
        public const int OpClassTaken = 111;
        public const int OpPlayerDown = 112;
        public const int OpPlayerRevived = 113;
        public const int OpError = 114;
        public const int OpState = -1;      // full authoritative state (set_state)
        public const int OpStatePatch = -2; // authoritative state patch (patch_state)

        // ── Phases (match Room) ──
        public const int PhaseLobby = 0;
        public const int PhaseBlackbox = 1;
        public const int PhaseClass = 2;
        public const int PhaseLaunch = 3;
        public const int PhaseStation = 4;
        public const int PhaseBlackout = 5;
        public const int PhaseGuard = 6;
        public const int PhaseEscape = 7;
        public const int PhaseSettled = 8;

        public const int ClassCount = 5;
        public const int WeaponCount = 7;
        public const int TaskCount = 5;
        public const int MinigameCount = 20;

        public static readonly string[] ClassNamesZh = { "突击兵 Darren", "医疗兵 Forrest", "工程兵 Case", "侦察兵 Matteo", "队长 Joseph" };
        public static readonly string[] ClassNamesEn = { "RIFLEMAN · Darren Watkins Jr.", "MEDIC · Forrest Waldron", "ENGINEER · Case Owen Baker", "SCOUT · Matteo O algo", "CAPTAIN · Joseph Bartolozzi" };
        public static readonly string[] ClassPerksZh = { "弹药 +25%", "扶起队友 ×2，可自救 1 次", "修理/解题速度 +30%", "移速 +15%，冲刺体力 +50%", "标记 Key：全队透视可见" };
        public static readonly Color[] ClassColors = { new Color(0.86f, 0.23f, 0.23f), new Color(0.22f, 0.45f, 0.85f), new Color(0.90f, 0.55f, 0.15f), new Color(0.25f, 0.62f, 0.30f), new Color(0.60f, 0.32f, 0.82f) };

        public static readonly string[] WeaponNamesZh = { "突击步枪", "冲锋枪", "霰弹枪", "手枪", "加特林", "电击枪", "信号枪" };
        // index → (damage, intervalMs, mag, reserve, rangeM)
        public static readonly int[] WeaponDamage = { 34, 22, 8, 25, 28, 0, 15 };
        public static readonly int[] WeaponIntervalMs = { 120, 75, 900, 250, 60, 800, 1500 };
        public static readonly int[] WeaponMag = { 30, 40, 6, 12, 200, 10, 1 };
        public static readonly int[] WeaponReserve = { 150, 200, 48, 60, 200, 30, 6 };
        public static readonly float[] WeaponRange = { 60f, 30f, 12f, 40f, 50f, 12f, 20f };

        public static readonly string[] TaskNamesZh = { "更换磁带", "更换气瓶", "重启反应堆", "对接口令", "抽保险丝" };
        public static readonly string[] TaskNamesEn = { "REPLACE TAPE", "REPLACE TANK", "RESTART REACTOR", "ENTER CODE", "PULL FUSE" };

        // Escape puzzle answer ranges (must match Room `ranges`).
        public static readonly int[] MinigameRanges = { 36, 100, 4, 4, 8, 5, 100, 8, 100, 100, 8, 100, 5, 5, 4, 100, 8, 4, 4, 9999 };

        public static string ClassName(int classId, string lang) =>
            lang == "zh" ? ClassNamesZh[Mathf.Clamp(classId, 0, ClassCount - 1)] : ClassNamesEn[Mathf.Clamp(classId, 0, ClassCount - 1)];
    }

    /// <summary>xorshift64* PRNG — byte-for-byte identical to the Rust Room's SharedRng.</summary>
    public struct SharedRng
    {
        private ulong s;
        public SharedRng(ulong seed) { s = seed == 0 ? 0x9E3779B97F4A7C15UL : seed; }
        public uint NextU32()
        {
            ulong x = s;
            x ^= x >> 12; x ^= x << 25; x ^= x >> 27;
            s = x;
            return (uint)((x * 0x2545F4914F6CDD1DUL) >> 32);
        }
        public int Range(int n) => (int)(NextU32() % (uint)Mathf.Max(1, n));
    }
}
