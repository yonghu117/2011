using System.Collections.Generic;
using Newtonsoft.Json.Linq;
using UnityEngine;
using UnityEngine.UI;

namespace Jupiter2011
{
    /// <summary>
    /// Builds and drives every screen from code: main menu, difficulty, lobby, black box,
    /// class select, in-game HUD + tablet, weapon menu, and settlement.
    /// </summary>
    public sealed class UIRoot : MonoBehaviour
    {
        public static UIRoot Instance { get; private set; }

        Canvas canvas;
        // Screens
        RectTransform mainMenu, difficultyMenu, lobby, classSelect, blackbox, hud, weaponMenu, results;
        // HUD elements
        Text hpText, ammoText, objectiveText, skipVoteText, toastText;
        Image hpBar, blackboxProgress, launchProgress;
        Text blackboxStatus;
        RectTransform teammateList;
        Text interactPrompt;
        RectTransform deathOverlay;
        readonly List<RectTransform> screens = new();

        void Awake() { Instance = this; }

        void Start()
        {
            canvas = UIUtil.EnsureCanvas(null);
            BuildMainMenu();
            BuildDifficulty();
            BuildLobby();
            BuildClassSelect();
            BuildBlackbox();
            BuildHUD();
            BuildWeaponMenu();
            BuildResults();
            ShowScreen(mainMenu);
        }

        RectTransform NewScreen(string name)
        {
            var p = UIUtil.Panel(canvas.transform, name);
            UIUtil.Stretch(p);
            screens.Add(p);
            return p;
        }

        void ShowScreen(RectTransform s)
        {
            foreach (var x in screens) x.gameObject.SetActive(x == s);
        }

        void BuildMainMenu()
        {
            mainMenu = NewScreen("MainMenu");
            UIUtil.Label(mainMenu, "Title", "2011 木星事件：黑匣子", 72).rectTransform.SetInsetAndSizeFromParentEdge(RectTransform.Edge.Top, 120, 140);
            var start = UIUtil.Button(mainMenu, "Start", I18n.L("start"), 40);
            UIUtil.SetRect((RectTransform)start.transform, new Vector2(0.5f, 0.5f), new Vector2(480, 110), new Vector2(0, 80));
            start.onClick.AddListener(() => { ShowScreen(difficultyMenu); });

            var diff = UIUtil.Button(mainMenu, "Difficulty", I18n.L("difficulty"), 30);
            UIUtil.SetRect((RectTransform)diff.transform, new Vector2(0.5f, 0.5f), new Vector2(480, 90), new Vector2(0, -60));
            diff.onClick.AddListener(() => ShowScreen(difficultyMenu));

            UIUtil.Label(mainMenu, "Credit", "Builda · Unity WebGL · 5P Co-op", 24).rectTransform.SetInsetAndSizeFromParentEdge(RectTransform.Edge.Bottom, 60, 60);
        }

        void BuildDifficulty()
        {
            difficultyMenu = NewScreen("Difficulty");
            var back = UIUtil.Button(difficultyMenu, "Back", "<", 32);
            UIUtil.SetRect((RectTransform)back.transform, new Vector2(0f, 1f), new Vector2(120, 80), new Vector2(80, -60));
            back.onClick.AddListener(() => ShowScreen(mainMenu));

            string[] names = { "简单", "普通", "困难", "噩梦" };
            for (int i = 0; i < 4; i++)
            {
                var b = UIUtil.Button(difficultyMenu, "D" + i, names[i], 34);
                UIUtil.SetRect((RectTransform)b.transform, new Vector2(0.5f, 0.5f), new Vector2(560, 110), new Vector2(0, 160 - i * 150));
                int d = i;
                b.onClick.AddListener(() =>
                {
                    GameSession.Instance.LocalDifficulty = d;
                    ShowScreen(lobby);
                    // Enter matchmaking.
                    _ = OnlineManager.Instance.StartMatchmakingAsync();
                });
            }
        }

        void BuildLobby()
        {
            lobby = NewScreen("Lobby");
            UIUtil.Label(lobby, "LobbyTitle", "大厅", 44).rectTransform.SetInsetAndSizeFromParentEdge(RectTransform.Edge.Top, 40, 80);
            UIUtil.Label(lobby, "Match", "", 30).rectTransform.SetInsetAndSizeFromParentEdge(RectTransform.Edge.Top, 130, 60);
        }

        void BuildClassSelect()
        {
            classSelect = NewScreen("ClassSelect");
            var title = UIUtil.Label(classSelect, "Title", "CHOOSE YOUR CLASS", 52);
            title.rectTransform.SetInsetAndSizeFromParentEdge(RectTransform.Edge.Top, 40, 90);

            for (int i = 0; i < JupiterConfig.ClassCount; i++)
            {
                var card = UIUtil.Panel(classSelect, "Card" + i);
                card.GetComponent<Image>().color = new Color(0.08f, 0.09f, 0.13f, 0.92f);
                UIUtil.SetRect(card, new Vector2(0.5f, 1f), new Vector2(900, 130), new Vector2(0, -150 - i * 145));
                var label = UIUtil.Label(card, "Lbl", "", 34);
                UIUtil.Stretch(label.rectTransform, 20);
                var b = card.gameObject.AddComponent<Button>();
                b.targetGraphic = card.GetComponent<Image>();
                int idx = i;
                b.onClick.AddListener(() => GameFlow.Instance.SelectClass(idx));
                ClassCards[i] = card;
                ClassCardLabels[i] = label;
            }
        }
        readonly RectTransform[] ClassCards = new RectTransform[5];
        readonly Text[] ClassCardLabels = new Text[5];

        void BuildBlackbox()
        {
            blackbox = NewScreen("Blackbox");
            var bg = blackbox.GetComponent<Image>();
            bg.color = Color.black;
            blackboxStatus = UIUtil.Label(blackbox, "Status", "RETRIEVING FLIGHT RECORDER", 40);
            blackboxStatus.rectTransform.SetInsetAndSizeFromParentEdge(RectTransform.Edge.Top, 300, 80);
            blackboxProgress = new GameObject("Bar", typeof(RectTransform), typeof(Image)).GetComponent<Image>();
            blackboxProgress.rectTransform.SetParent(blackbox, false);
            blackboxProgress.color = new Color(0.85f, 0.2f, 0.2f);
            UIUtil.SetRect(blackboxProgress.rectTransform, new Vector2(0.5f, 0.5f), new Vector2(0, 30), new Vector2(0, 0));
            var track = new GameObject("Track", typeof(RectTransform), typeof(Image)).GetComponent<Image>();
            track.rectTransform.SetParent(blackbox, false);
            track.color = new Color(0.2f, 0.2f, 0.2f);
            UIUtil.SetRect(track.rectTransform, new Vector2(0.5f, 0.5f), new Vector2(1200, 30), new Vector2(0, 0));

            skipVoteText = UIUtil.Label(blackbox, "SkipVote", "", 30);
            skipVoteText.rectTransform.SetInsetAndSizeFromParentEdge(RectTransform.Edge.Bottom, 120, 60);
            var skip = UIUtil.Button(blackbox, "Skip", I18n.L("skip"), 28);
            UIUtil.SetRect((RectTransform)skip.transform, new Vector2(0.5f, 1f), new Vector2(220, 90), new Vector2(240, -80));
            skip.onClick.AddListener(() => GameFlow.Instance.VoteSkip(true));
        }

        void BuildHUD()
        {
            hud = NewScreen("HUD");
            hud.GetComponent<Image>().color = new Color(0, 0, 0, 0); // transparent HUD

            // Health + ammo top-left.
            var hpLabel = UIUtil.Label(hud, "HpLabel", I18n.L("hp"), 26, TextAnchor.MiddleLeft);
            UIUtil.SetRect(hpLabel.rectTransform, new Vector2(0f, 1f), new Vector2(200, 40), new Vector2(120, -60));
            hpText = UIUtil.Label(hud, "HpText", "3", 40, TextAnchor.MiddleLeft);
            UIUtil.SetRect(hpText.rectTransform, new Vector2(0f, 1f), new Vector2(200, 60), new Vector2(120, -110));

            ammoText = UIUtil.Label(hud, "AmmoText", "30 / 150", 30, TextAnchor.MiddleLeft);
            UIUtil.SetRect(ammoText.rectTransform, new Vector2(0f, 1f), new Vector2(300, 50), new Vector2(120, -170));

            // Objective (tablet) bottom-center.
            objectiveText = UIUtil.Label(hud, "Objective", "", 30);
            UIUtil.SetRect(objectiveText.rectTransform, new Vector2(0.5f, 0f), new Vector2(900, 90), new Vector2(0, 70));

            teammateList = UIUtil.Panel(hud, "Teammates");
            teammateList.GetComponent<Image>().color = new Color(0, 0, 0, 0.4f);
            UIUtil.SetRect(teammateList, new Vector2(0f, 0.5f), new Vector2(340, 400), new Vector2(20, 0));

            interactPrompt = UIUtil.Label(hud, "Interact", "", 30);
            UIUtil.SetRect(interactPrompt.rectTransform, new Vector2(0.5f, 0.5f), new Vector2(600, 60), new Vector2(0, -60));
            interactPrompt.text = "";

            toastText = UIUtil.Label(hud, "Toast", "", 26);
            UIUtil.SetRect(toastText.rectTransform, new Vector2(0.5f, 0f), new Vector2(900, 60), new Vector2(0, 180));
            toastText.text = "";

            deathOverlay = UIUtil.Panel(hud, "DeathOverlay");
            deathOverlay.GetComponent<Image>().color = new Color(0.5f, 0, 0, 0.5f);
            UIUtil.Stretch(deathOverlay);
            UIUtil.Label(deathOverlay, "DeathText", "YOU DIED", 60);
            deathOverlay.gameObject.SetActive(false);

            // Mobile fire button.
            var fire = UIUtil.Button(hud, "Fire", "🔫", 40);
            UIUtil.SetRect((RectTransform)fire.transform, new Vector2(1f, 0f), new Vector2(200, 200), new Vector2(-160, 160));
            var fireBtn = fire;
            var ev = fire.gameObject.AddComponent<UnityEngine.EventSystems.EventTrigger>();
            var down = new UnityEngine.EventSystems.EventTrigger.Entry { eventID = UnityEngine.EventSystems.EventTriggerType.PointerDown };
            down.callback.AddListener(_ => AutoFire = true);
            ev.triggers.Add(down);
            var up = new UnityEngine.EventSystems.EventTrigger.Entry { eventID = UnityEngine.EventSystems.EventTriggerType.PointerUp };
            up.callback.AddListener(_ => AutoFire = false);
            ev.triggers.Add(up);
        }

        public bool AutoFire;

        void BuildWeaponMenu()
        {
            weaponMenu = NewScreen("WeaponMenu");
            UIUtil.Label(weaponMenu, "Title", "军械库", 44).rectTransform.SetInsetAndSizeFromParentEdge(RectTransform.Edge.Top, 40, 80);
            for (int i = 0; i < JupiterConfig.WeaponCount; i++)
            {
                var b = UIUtil.Button(weaponMenu, "W" + i, JupiterConfig.WeaponNamesZh[i], 30);
                UIUtil.SetRect((RectTransform)b.transform, new Vector2(0.5f, 1f), new Vector2(600, 90), new Vector2(0, -130 - i * 100));
                int w = i;
                b.onClick.AddListener(() =>
                {
                    if (PlayerRegistry.Instance != null && PlayerRegistry.Instance.localWeapon != null)
                        PlayerRegistry.Instance.localWeapon.SetSlot(0, w);
                    ShowScreen(hud);
                });
            }
        }

        void BuildResults()
        {
            results = NewScreen("Results");
        }

        // ── Called by GameFlow ──
        public void ShowPhase(int phase)
        {
            switch (phase)
            {
                case JupiterConfig.PhaseLobby: ShowScreen(lobby); break;
                case JupiterConfig.PhaseBlackbox: ShowScreen(blackbox); break;
                case JupiterConfig.PhaseClass: ShowScreen(classSelect); break;
                case JupiterConfig.PhaseLaunch:
                case JupiterConfig.PhaseStation:
                case JupiterConfig.PhaseBlackout:
                case JupiterConfig.PhaseGuard:
                case JupiterConfig.PhaseEscape:
                    ShowScreen(hud);
                    if (phase == JupiterConfig.PhaseGuard) ShowWeaponMenu();
                    break;
                case JupiterConfig.PhaseSettled: ShowScreen(results); break;
            }
        }

        public void Refresh(GameStateSnapshot s)
        {
            UpdateLobby(s);
            UpdateClassCards(s);
            UpdateBlackbox(s);
            UpdateHud(s);
            if (s.Phase == JupiterConfig.PhaseEscape)
                objectiveText.text = I18n.L("launch_progress_fmt", (int)(s.EscapeProgress * 100f / 20f), s.EscapeProgress);
        }

        void UpdateLobby(GameStateSnapshot s)
        {
            if (!lobby.gameObject.activeSelf) return;
            int n = 0;
            foreach (var kv in s.Players) if (((JObject)kv.Value)?["online"] is bool b && b) n++;
            var match = lobby.Find("Match");
            if (match != null) match.GetComponent<Text>().text = I18n.L("matched_fmt", n);
        }

        void UpdateClassCards(GameStateSnapshot s)
        {
            if (!classSelect.gameObject.activeSelf) return;
            var taken = new Dictionary<int, string>();
            foreach (var kv in s.Players)
            {
                var p = kv.Value as JObject;
                if (p == null) continue;
                int c = (int?)p["classId"] ?? -1;
                if (c >= 0) taken[c] = kv.Key;
            }
            for (int i = 0; i < JupiterConfig.ClassCount; i++)
            {
                if (taken.TryGetValue(i, out var uid))
                {
                    ClassCardLabels[i].text = $"✓ {JupiterConfig.ClassName(i, I18n.Lang)} — {GameSession.Instance.ProfileFor(uid).nickname}";
                    ClassCards[i].GetComponent<Image>().color = new Color(0.2f, 0.25f, 0.2f, 0.9f);
                }
                else
                {
                    ClassCardLabels[i].text = $"{JupiterConfig.ClassName(i, I18n.Lang)}\n{JupiterConfig.ClassPerksZh[i]}";
                    ClassCards[i].GetComponent<Image>().color = new Color(0.08f, 0.09f, 0.13f, 0.92f);
                }
            }
        }

        void UpdateBlackbox(GameStateSnapshot s)
        {
            if (!blackbox.gameObject.activeSelf) return;
            float total = 90000f;
            float rem = Mathf.Max(0, s.BlackboxRemainingMs);
            float pct = 1f - rem / total;
            blackboxProgress.rectTransform.SetSizeWithCurrentAnchors(RectTransform.Axis.Horizontal, 1200f * pct);
            int yes = (int?)s.Raw["skipYes"] ?? 0;
            int tot = 0;
            foreach (var kv in s.Players) tot++;
            skipVoteText.text = I18n.L("skip_vote_fmt", yes, tot);
        }

        void UpdateHud(GameStateSnapshot s)
        {
            var me = s.Players[GameSession.Instance.MyUserId] as JObject;
            if (me != null)
            {
                int hp = (int?)me["hp"] ?? 0;
                int maxHp = (int?)me["maxHp"] ?? 3;
                hpText.text = $"{hp} / {maxHp}";
                bool downed = (bool?)me["downed"] ?? false;
                bool alive = (bool?)me["alive"] ?? true;
                ShowDeathOverlay(!alive ? 2 : (downed ? 1 : 0));
            }
            UpdateObjective(s);
            UpdateTeammates(s);
        }

        void UpdateObjective(GameStateSnapshot s)
        {
            switch (s.Phase)
            {
                case JupiterConfig.PhaseLaunch: objectiveText.text = I18n.L("go_launch"); break;
                case JupiterConfig.PhaseStation:
                    {
                        int idx = 0;
                        for (int i = 0; i < 5; i++) if (s.Tasks.Count > i && (bool?)s.Tasks[i] == true) idx = i + 1;
                        if (idx >= 5) objectiveText.text = I18n.L("restore_power");
                        else objectiveText.text = I18n.L("tasks") + $": {idx}/5";
                    }
                    break;
                case JupiterConfig.PhaseBlackout: objectiveText.text = I18n.L("no_power") + " — " + I18n.L("restore_power"); break;
                case JupiterConfig.PhaseGuard: objectiveText.text = I18n.L("get_weapon"); break;
                case JupiterConfig.PhaseEscape: objectiveText.text = I18n.L("get_to_pod"); break;
            }
        }

        void UpdateTeammates(GameStateSnapshot s)
        {
            foreach (Transform c in teammateList) Destroy(c.gameObject);
            float y = 0;
            foreach (var kv in s.Players)
            {
                var p = kv.Value as JObject;
                if (p == null) continue;
                var profile = GameSession.Instance.ProfileFor(kv.Key);
                int hp = (int?)p["hp"] ?? 0;
                int maxHp = (int?)p["maxHp"] ?? 1;
                string name = profile.nickname;
                if (kv.Key == GameSession.Instance.MyUserId) name += " (你)";
                var t = UIUtil.Label(teammateList, "T", $"{name}  {hp}/{maxHp}", 24, TextAnchor.MiddleLeft);
                UIUtil.SetRect(t.rectTransform, new Vector2(0f, 1f), new Vector2(320, 50), new Vector2(10, -y));
                y += 56;
            }
        }

        public void UpdateAmmo(int ammo)
        {
            if (ammoText != null) ammoText.text = $"{ammo}";
        }

        public void OnSkipVote(JObject m)
        {
            int yes = (int?)m["yes"] ?? 0;
            int total = (int?)m["total"] ?? 0;
            skipVoteText.text = I18n.L("skip_vote_fmt", yes, total);
        }

        public void OnSkipResult() { ShowScreen(classSelect); }

        public void OnClassTaken(JObject m)
        {
            ShowToast(I18n.L("class_taken"));
        }

        public void FlashObjective(int taskId)
        {
            objectiveText.text = JupiterConfig.TaskNamesZh[Mathf.Clamp(taskId, 0, 4)] + " ✓";
            objectiveText.color = new Color(1f, 0.7f, 0.1f);
            CancelInvoke(nameof(ResetObjectiveColor));
            Invoke(nameof(ResetObjectiveColor), 1f);
        }

        void ResetObjectiveColor() => objectiveText.color = Color.white;

        public void OnHit(JObject m)
        {
            // Minor feedback handled by KeyMonster; nothing HUD-specific.
        }

        public void ShowToast(string msg)
        {
            if (toastText == null) return;
            toastText.text = msg;
            CancelInvoke(nameof(ClearToast));
            Invoke(nameof(ClearToast), 2f);
        }

        void ClearToast() => toastText.text = "";

        public void ShowDeathOverlay(int state) // 0 none, 1 downed, 2 dead
        {
            if (deathOverlay == null) return;
            deathOverlay.gameObject.SetActive(state > 0);
            var t = deathOverlay.GetComponentInChildren<Text>();
            if (t != null) t.text = state == 2 ? "YOU DIED" : I18n.L("revive");
        }

        public void ShowWeaponMenu() { if (weaponMenu != null) weaponMenu.gameObject.SetActive(true); }

        public void ShowSettlement(JObject m)
        {
            bool success = (bool?)m["success"] ?? false;
            var t = UIUtil.Label(results, "Result", success ? I18n.L("victory") : I18n.L("defeat"), 60);
            t.rectTransform.SetInsetAndSizeFromParentEdge(RectTransform.Edge.Top, 200, 100);
            t.color = success ? Color.green : Color.red;

            // Build stats rows.
            float y = 360;
            var stats = m["stats"] as JObject;
            if (stats != null)
            {
                foreach (var kv in stats)
                {
                    var s = kv.Value as JObject;
                    if (s == null) continue;
                    string name = (string)s["nickname"] ?? kv.Key;
                    int kills = (int?)s["kills"] ?? 0;
                    bool survived = (bool?)s["survived"] ?? false;
                    var row = UIUtil.Label(results, "Row", $"{name}  ·  {I18n.L("kills")} {kills}  ·  {(survived ? "✓" : "†")}", 28);
                    UIUtil.SetRect(row.rectTransform, new Vector2(0.5f, 1f), new Vector2(900, 50), new Vector2(0, -y));
                    y += 60;
                }
            }

            var again = UIUtil.Button(results, "Again", I18n.L("play_again"), 32);
            UIUtil.SetRect((RectTransform)again.transform, new Vector2(0.5f, 0f), new Vector2(400, 100), new Vector2(-220, 120));
            again.onClick.AddListener(() =>
            {
                _ = OnlineManager.Instance.ReturnToMenuAsync();
                ShowScreen(mainMenu);
            });
        }

        public void SetInteractPrompt(string text) { if (interactPrompt != null) interactPrompt.text = text; }
    }
}
