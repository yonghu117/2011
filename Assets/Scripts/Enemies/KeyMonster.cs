using Newtonsoft.Json.Linq;
using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// The Key monster: a brass human-faced key that floats and bobs up and down, with a
    /// world-space health bar, hit flash, damage numbers, captain red outline, and death shatter.
    /// Rendering is driven by the authoritative Room state; local visuals only.
    /// </summary>
    public sealed class KeyMonster : MonoBehaviour
    {
        public int KeyId;
        public bool Elite;

        Transform sprite;
        Transform outline;
        Transform hpBar;
        TextMesh hpText;
        TextMesh markLabel;
        Renderer spriteRenderer;
        Material spriteMat;
        Color baseColor = new Color(0.78f, 0.62f, 0.32f); // brass
        float bobPhase;
        int lastHp = -1;
        float hitFlashUntil;

        static Texture2D keyTex;

        public void Build(int id, bool elite, Vector3 pos)
        {
            KeyId = id;
            Elite = elite;
            transform.position = pos;

            if (keyTex == null) keyTex = Resources.Load<Texture2D>("key");

            sprite = new GameObject("KeySprite").transform;
            sprite.SetParent(transform, false);
            var q = GameObject.CreatePrimitive(PrimitiveType.Quad);
            Destroy(q.GetComponent<Collider>());
            q.name = "Sprite";
            q.transform.SetParent(sprite, false);
            q.transform.localScale = new Vector3(0.8f, 1.55f, 1f);
            spriteRenderer = q.GetComponent<Renderer>();
            spriteMat = new Material(Shader.Find("Unlit/Texture"));
            spriteMat.color = baseColor;
            if (keyTex != null) spriteMat.mainTexture = keyTex;
            spriteRenderer.sharedMaterial = spriteMat;

            // Collider for raycast hit (a tall box).
            var box = gameObject.AddComponent<BoxCollider>();
            box.center = new Vector3(0, 1f, 0);
            box.size = new Vector3(0.8f, 2.4f, 0.4f);

            // Outline (captain mark) — a red rim behind the sprite.
            outline = new GameObject("Outline").transform;
            outline.SetParent(sprite, false);
            var oq = GameObject.CreatePrimitive(PrimitiveType.Quad);
            Destroy(oq.GetComponent<Collider>());
            oq.transform.SetParent(outline, false);
            oq.transform.localPosition = new Vector3(0, 0, 0.01f);
            oq.transform.localScale = new Vector3(1.06f, 1.06f, 1f);
            var om = new Material(Shader.Find("Unlit/Color")) { color = new Color(1f, 0.125f, 0.125f) };
            var or = oq.GetComponent<Renderer>();
            or.sharedMaterial = om;
            or.shadowCastingMode = UnityEngine.Rendering.ShadowCastingMode.Off;
            outline.gameObject.SetActive(false);

            // Health bar above.
            hpBar = new GameObject("HPBar").transform;
            hpBar.SetParent(transform, false);
            hpBar.localPosition = new Vector3(0, 2.6f, 0);
            var bg = GameObject.CreatePrimitive(PrimitiveType.Quad);
            Destroy(bg.GetComponent<Collider>());
            bg.transform.SetParent(hpBar, false);
            bg.transform.localScale = new Vector3(1.4f, 0.18f, 1f);
            bg.GetComponent<Renderer>().sharedMaterial = new Material(Shader.Find("Unlit/Color")) { color = Color.black };

            var fill = GameObject.CreatePrimitive(PrimitiveType.Quad);
            Destroy(fill.GetComponent<Collider>());
            fill.name = "Fill";
            fill.transform.SetParent(hpBar, false);
            fill.transform.localPosition = new Vector3(0, 0, -0.01f);
            fill.transform.localScale = new Vector3(1.4f, 0.18f, 1f);
            fill.GetComponent<Renderer>().sharedMaterial = new Material(Shader.Find("Unlit/Color")) { color = new Color(0.85f, 0.2f, 0.2f) };

            var nt = new GameObject("Name");
            nt.transform.SetParent(hpBar, false);
            nt.transform.localPosition = new Vector3(0, 0.25f, 0);
            hpText = nt.AddComponent<TextMesh>();
            hpText.characterSize = 0.1f; hpText.fontSize = 48;
            hpText.anchor = TextAnchor.MiddleCenter; hpText.alignment = TextAlignment.Center;
            hpText.font = Fonts.Get(); hpText.color = Color.white;
            hpText.text = Elite ? "Elite Key" : "Key";
        }

        public void Sync(JObject data)
        {
            float x = (float?)data["x"] ?? transform.position.x;
            float z = (float?)data["z"] ?? transform.position.z;
            int hp = (int?)data["hp"] ?? lastHp;
            int maxHp = (int?)data["maxHp"] ?? 1;
            long markUntil = (long?)data["markUntilMs"] ?? 0;
            bool marked = markUntil > 0 && (System.DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() < markUntil);

            Vector3 target = new Vector3(x, 0, z);
            transform.position = Vector3.Lerp(transform.position, target, 12f * Time.deltaTime);

            bobPhase += Time.deltaTime * (Mathf.PI * 2f / 1.2f);
            float bob = Mathf.Sin(bobPhase) * 0.3f;
            sprite.localPosition = new Vector3(0, 1.4f + bob, 0);

            if (hp != lastHp)
            {
                if (hp < lastHp) FlashWhite();
                lastHp = hp;
                UpdateHpBar(hp, maxHp);
            }

            outline.gameObject.SetActive(marked);
            if (marked) outline.localPosition = new Vector3(0, 1.4f + bob, 0.02f);
            if (markLabel != null) markLabel.gameObject.SetActive(marked);

            // Billboard toward camera.
            if (Camera.main != null)
            {
                transform.rotation = Quaternion.LookRotation(transform.position - Camera.main.transform.position);
            }

            if (Time.time < hitFlashUntil && spriteMat != null)
                spriteMat.color = Color.white;
            else if (spriteMat != null)
                spriteMat.color = baseColor;
        }

        void UpdateHpBar(int hp, int maxHp)
        {
            if (hpBar == null) return;
            var fill = hpBar.Find("Fill");
            if (fill == null) return;
            float pct = Mathf.Clamp01((float)hp / Mathf.Max(1, maxHp));
            fill.localScale = new Vector3(1.4f * pct, 0.18f, 1f);
            fill.localPosition = new Vector3(-1.4f * (1f - pct) / 2f, 0, -0.01f);
        }

        void FlashWhite() => hitFlashUntil = Time.time + 0.1f;

        public void ShowDamage(int dmg)
        {
            var go = new GameObject("Dmg");
            go.transform.SetParent(transform, false);
            go.transform.localPosition = new Vector3(Random.Range(-0.3f, 0.3f), 2.2f, 0);
            var tm = go.AddComponent<TextMesh>();
            tm.text = dmg.ToString();
            tm.fontSize = 48; tm.characterSize = 0.1f;
            tm.anchor = TextAnchor.MiddleCenter; tm.alignment = TextAlignment.Center;
            tm.font = Fonts.Get(); tm.color = Color.yellow;
            Destroy(go, 0.7f);
        }

        public void Shatter()
        {
            for (int i = 0; i < 8; i++)
            {
                var frag = GameObject.CreatePrimitive(PrimitiveType.Cube);
                frag.transform.position = transform.position + Vector3.up * 1.2f;
                frag.transform.localScale = Vector3.one * 0.12f;
                frag.GetComponent<Renderer>().sharedMaterial = new Material(Shader.Find("Standard")) { color = baseColor };
                var rb = frag.AddComponent<Rigidbody>();
                rb.AddForce(Random.insideUnitSphere * 3f, ForceMode.Impulse);
                rb.AddTorque(Random.insideUnitSphere * 5f);
                Destroy(frag, 1.5f);
            }
            Destroy(gameObject);
        }
    }
}
