using System.Collections.Generic;
using Newtonsoft.Json.Linq;
using UnityEngine;
using UnityEngine.UI;

namespace Jupiter2011
{
    /// <summary>
    /// Escape-sequence 20-puzzle solver UI. Each puzzle's correct answer is deterministically
    /// derived from the Room's `escapeSeed` using the shared xorshift PRNG, so the client can
    /// render the puzzle and the Room validates the submitted answer independently.
    /// </summary>
    public sealed class MinigameController : MonoBehaviour
    {
        public RectTransform panel;
        Text title, prompt;
        readonly List<Button> optionButtons = new();
        long seed;
        int currentIndex;
        int correctAnswer;
        float lockUntil;
        int[] currentOptions;

        static readonly string[] TitlesZh =
        {
            "断线重连", "电压校准", "摩斯电码", "旋转阀门", "转盘锁",
            "阀门序列", "氧气配比", "管道通断", "声波对频", "负重配平",
            "电容放电", "坐标输入", "风扇反转", "保险丝", "齿轮啮合",
            "压力泄放", "线路迷宫", "频段搜索", "多重联锁", "发射码输入",
        };

        void Start()
        {
            if (panel != null) panel.gameObject.SetActive(false);
        }

        public bool Started { get; private set; }

        public void BeginEscape(long seedValue)
        {
            seed = seedValue;
            currentIndex = 0;
            BuildPanel();
            Present(currentIndex);
            Started = true;
        }

        public void Reset()
        {
            Started = false;
            if (panel != null) panel.gameObject.SetActive(false);
        }

        void BuildPanel()
        {
            if (panel != null) return;
            var canvas = UIUtil.EnsureCanvas(null);
            panel = UIUtil.Panel(canvas.transform, "Minigame");
            UIUtil.Stretch(panel);
            var titleRt = NewChildRect(panel, new Vector2(0.5f, 1f), new Vector2(1200, 120), new Vector2(0, -80));
            title = UIUtil.Label(panel, "Title", "", 48);

            var promptRt = NewChildRect(panel, new Vector2(0.5f, 0.5f), new Vector2(1200, 160), new Vector2(0, 80));
            prompt = UIUtil.Label(panel, "Prompt", "", 34);

            for (int i = 0; i < 4; i++)
            {
                var rt = NewChildRect(panel, new Vector2(0.5f, 0.5f), new Vector2(640, 120), new Vector2(0, -80 - i * 150));
                var b = UIUtil.Button(panel, "Opt" + i, "", 40);
                var idx = i;
                b.onClick.AddListener(() => Choose(idx));
                optionButtons.Add(b);
            }
        }

        static RectTransform NewChildRect(RectTransform parent, Vector2 anchor, Vector2 size, Vector2 pos)
        {
            var rt = new GameObject("Child", typeof(RectTransform)).GetComponent<RectTransform>();
            rt.SetParent(parent, false);
            UIUtil.SetRect(rt, anchor, size, pos);
            return rt;
        }

        public void Present(int index)
        {
            currentIndex = index;
            var rng = new SharedRng((ulong)seed);
            for (int i = 0; i < index; i++) rng.NextU32();
            correctAnswer = index == 19 ? CodeAnswer((ulong)seed, index) : rng.Range(JupiterConfig.MinigameRanges[index]);

            // 4 options: correct + 3 decoys.
            var opts = new HashSet<int> { correctAnswer };
            while (opts.Count < 4)
            {
                int decoy = index == 19
                    ? correctAnswer + rng.Range(5000) - 2500
                    : rng.Range(JupiterConfig.MinigameRanges[index]);
                if (decoy != correctAnswer) opts.Add(decoy);
            }
            currentOptions = new int[4];
            int k = 0;
            foreach (var o in opts) currentOptions[k++] = o;
            Shuffle(currentOptions, rng);

            title.text = $"{index + 1}/20 · {TitlesZh[Mathf.Min(index, TitlesZh.Length - 1)]}";
            prompt.text = I18n.L("submit");
            for (int i = 0; i < optionButtons.Count; i++)
            {
                optionButtons[i].GetComponentInChildren<Text>().text = currentOptions[i].ToString();
                optionButtons[i].interactable = true;
            }
            panel.gameObject.SetActive(true);
        }

        void Choose(int optionIdx)
        {
            if (Time.time < lockUntil) return;
            GameFlow.Instance.MinigameSubmit(currentOptions[optionIdx]);
        }

        public void OnResult(JObject m)
        {
            bool correct = (bool?)m["correct"] ?? false;
            int progress = (int?)m["progress"] ?? 0;
            if (correct)
            {
                if (progress >= JupiterConfig.MinigameCount) { Reset(); return; }
                Present(progress);
            }
            else
            {
                lockUntil = Time.time + 10f;
                prompt.text = I18n.L("submit") + " — X";
                // Re-present after lockout.
                StartCoroutine(RePresentAfter(10f));
            }
        }

        System.Collections.IEnumerator RePresentAfter(float seconds)
        {
            yield return new WaitForSeconds(seconds);
            Present(currentIndex);
        }

        static int CodeAnswer(ulong seed, int index)
        {
            var rng = new SharedRng(seed);
            for (int i = 0; i < index; i++) rng.NextU32();
            int v = 0;
            for (int i = 0; i < 12; i++) v = v * 10 + rng.Range(10);
            return Mathf.Abs(v);
        }

        static void Shuffle(int[] arr, SharedRng rng)
        {
            for (int i = arr.Length - 1; i > 0; i--)
            {
                int j = rng.Range(i + 1);
                (arr[i], arr[j]) = (arr[j], arr[i]);
            }
        }
    }
}
