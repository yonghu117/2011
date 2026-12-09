using System.Collections.Generic;
using Builda;

namespace Jupiter2011
{
    /// <summary>
    /// Minimal bilingual string table. The game ships Simplified Chinese (zh) and English (en).
    /// Language is read once from BuildaSDK.RuntimeLanguage() and falls back to zh.
    /// </summary>
    public static class I18n
    {
        static readonly Dictionary<string, Dictionary<string, string>> Table = new Dictionary<string, Dictionary<string, string>>
        {
            ["start"] = new() { ["zh"] = "开始游戏", ["en"] = "START" },
            ["difficulty"] = new() { ["zh"] = "难度", ["en"] = "DIFFICULTY" },
            ["roster"] = new() { ["zh"] = "角色图鉴", ["en"] = "ROSTER" },
            ["records"] = new() { ["zh"] = "战绩", ["en"] = "RECORDS" },
            ["settings"] = new() { ["zh"] = "设置", ["en"] = "SETTINGS" },
            ["easy"] = new() { ["zh"] = "简单", ["en"] = "EASY" },
            ["normal"] = new() { ["zh"] = "普通", ["en"] = "NORMAL" },
            ["hard"] = new() { ["zh"] = "困难", ["en"] = "HARD" },
            ["nightmare"] = new() { ["zh"] = "噩梦", ["en"] = "NIGHTMARE" },
            ["matched_fmt"] = new() { ["zh"] = "已匹配 {0}/5", ["en"] = "MATCHED {0}/5" },
            ["choose_class"] = new() { ["zh"] = "选择职业", ["en"] = "CHOOSE YOUR CLASS" },
            ["class_taken"] = new() { ["zh"] = "该职业已被选择", ["en"] = "CLASS ALREADY TAKEN" },
            ["skip"] = new() { ["zh"] = "跳过", ["en"] = "SKIP" },
            ["skip_vote_fmt"] = new() { ["zh"] = "跳过录音 {0}/{1}", ["en"] = "SKIP RECORDING {0}/{1}" },
            ["retrieving"] = new() { ["zh"] = "正在读取飞行记录", ["en"] = "RETRIEVING FLIGHT RECORDER" },
            ["go_launch"] = new() { ["zh"] = "前往发射台", ["en"] = "GO TO LAUNCH PAD" },
            ["its_in_vents"] = new() { ["zh"] = "它在通风管里！", ["en"] = "IT'S IN THE VENTS!" },
            ["no_power"] = new() { ["zh"] = "NO POWER", ["en"] = "NO POWER" },
            ["restore_power"] = new() { ["zh"] = "恢复电力", ["en"] = "RESTORE POWER" },
            ["get_weapon"] = new() { ["zh"] = "拿取武器", ["en"] = "TAKE A WEAPON" },
            ["get_to_pod"] = new() { ["zh"] = "前往逃生舱", ["en"] = "GET TO THE POD" },
            ["launch_progress_fmt"] = new() { ["zh"] = "发射进度 {0}% · 题 {1}/20", ["en"] = "LAUNCH {0}% · PUZZLE {1}/20" },
            ["victory"] = new() { ["zh"] = "成功撤离", ["en"] = "EVACUATED" },
            ["defeat"] = new() { ["zh"] = "任务失败", ["en"] = "MISSION FAILED" },
            ["play_again"] = new() { ["zh"] = "再来一局", ["en"] = "PLAY AGAIN" },
            ["back_lobby"] = new() { ["zh"] = "回到大厅", ["en"] = "BACK TO LOBBY" },
            ["connecting"] = new() { ["zh"] = "连接中…", ["en"] = "CONNECTING…" },
            ["matching"] = new() { ["zh"] = "匹配中…", ["en"] = "MATCHMAKING…" },
            ["revive"] = new() { ["zh"] = "扶起", ["en"] = "REVIVE" },
            ["mark"] = new() { ["zh"] = "标记 Key", ["en"] = "MARK KEY" },
            ["ammo"] = new() { ["zh"] = "弹药", ["en"] = "AMMO" },
            ["hp"] = new() { ["zh"] = "生命", ["en"] = "HP" },
            ["kills"] = new() { ["zh"] = "击杀", ["en"] = "KILLS" },
            ["tasks"] = new() { ["zh"] = "完成任务", ["en"] = "TASKS DONE" },
            ["survive_time"] = new() { ["zh"] = "存活时间", ["en"] = "TIME ALIVE" },
            ["solver"] = new() { ["zh"] = "解题者", ["en"] = "SOLVER" },
            ["submit"] = new() { ["zh"] = "提交", ["en"] = "SUBMIT" },
            ["interact"] = new() { ["zh"] = "交互", ["en"] = "INTERACT" },
        };

        public static string Lang = "zh";

        public static void Init()
        {
            var l = BuildaSDK.RuntimeLanguage();
            Lang = (l == "en") ? "en" : "zh";
        }

        public static string L(string key)
        {
            if (Table.TryGetValue(key, out var d))
            {
                if (d.TryGetValue(Lang, out var v)) return v;
                if (d.TryGetValue("en", out v)) return v;
            }
            return key;
        }

        public static string L(string key, params object[] args) => string.Format(L(key), args);
    }
}
