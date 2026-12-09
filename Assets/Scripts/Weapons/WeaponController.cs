using Newtonsoft.Json.Linq;
using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// Local first-person weapon handling: raycast fire, 7 weapon types, local cooldown/ammo
    /// display, and simple primitive gun/arm visuals. Damage is Room-authoritative.
    /// </summary>
    public sealed class WeaponController : MonoBehaviour
    {
        public Camera cam;
        public Transform armsRoot;
        public LayerMask keyLayer = ~0;

        public int PrimarySlot = 0;
        public int SecondarySlot = 3;
        public bool UsingSecondary;

        int weaponIndex => UsingSecondary ? SecondarySlot : PrimarySlot;
        float lastFire;
        int localAmmo = 30;

        Transform gunModel;

        void Awake()
        {
            if (cam == null) cam = Camera.main;
            BuildArms();
        }

        void Update()
        {
            bool fire = Input.GetButton("Fire1") || (Input.touchCount > 0);
            if (fire) TryFire();
            if (Input.GetKeyDown(KeyCode.Alpha1)) SetSlot(0, PrimarySlot);
            if (Input.GetKeyDown(KeyCode.Alpha2)) SetSlot(1, SecondarySlot);
            if (Input.GetKeyDown(KeyCode.F)) TryMarkKey();
            SyncAmmoFromState();
        }

        void TryMarkKey()
        {
            Ray ray = cam != null ? cam.ViewportPointToRay(new Vector3(0.5f, 0.5f, 0)) : new Ray();
            if (Physics.Raycast(ray, out var hit, 60f, keyLayer))
            {
                var km = hit.collider.GetComponentInParent<KeyMonster>();
                if (km != null) GameFlow.Instance?.MarkKey(km.KeyId);
            }
        }

        public void SetSlot(int slot, int weapon)
        {
            if (slot == 0) PrimarySlot = weapon; else SecondarySlot = weapon;
            UsingSecondary = slot == 1;
            GameFlow.Instance?.SwitchWeapon(slot, weapon);
            RebuildGun();
        }

        void TryFire()
        {
            int idx = weaponIndex;
            float interval = JupiterConfig.WeaponIntervalMs[idx] / 1000f;
            if (Time.time - lastFire < interval) return;
            if (localAmmo <= 0) return;

            Ray ray = cam != null ? cam.ViewportPointToRay(new Vector3(0.5f, 0.5f, 0)) : new Ray();
            int keyId = -1;
            if (Physics.Raycast(ray, out var hit, JupiterConfig.WeaponRange[idx], keyLayer))
            {
                var km = hit.collider.GetComponentInParent<KeyMonster>();
                if (km != null) keyId = km.KeyId;
            }
            // Fire even without a hit (muzzle flash feel); Room validates the target.
            lastFire = Time.time;
            localAmmo = Mathf.Max(0, localAmmo - 1);
            GameFlow.Instance?.Shoot(Mathf.Max(0, keyId), idx);
            UIRoot.Instance?.UpdateAmmo(localAmmo);
        }

        void SyncAmmoFromState()
        {
            var me = GameSession.Instance?.State.Players?[GameSession.Instance.MyUserId] as JObject;
            if (me == null) return;
            int ammo = (int?)me["ammo"] ?? localAmmo;
            if (ammo != localAmmo) { localAmmo = ammo; UIRoot.Instance?.UpdateAmmo(ammo); }
            int wp = (int?)me["weaponPrimary"] ?? PrimarySlot;
            int ws = (int?)me["weaponSecondary"] ?? SecondarySlot;
            if (wp != PrimarySlot) PrimarySlot = wp;
            if (ws != SecondarySlot) SecondarySlot = ws;
        }

        void BuildArms()
        {
            if (armsRoot == null) return;
            var color = new Color(0.9f, 0.75f, 0.6f);
            MakeCube("ArmL", armsRoot, new Vector3(0.12f, 0.12f, 0.4f), new Vector3(-0.25f, -0.2f, 0.4f), color);
            MakeCube("ArmR", armsRoot, new Vector3(0.12f, 0.12f, 0.4f), new Vector3(0.25f, -0.2f, 0.4f), color);
            RebuildGun();
        }

        void RebuildGun()
        {
            if (gunModel != null) Destroy(gunModel.gameObject);
            if (armsRoot == null) return;
            var gun = new GameObject("Gun");
            gun.transform.SetParent(armsRoot, false);
            gun.transform.localPosition = new Vector3(0.2f, -0.18f, 0.45f);
            var dark = new Color(0.15f, 0.15f, 0.17f);
            MakeCube("Barrel", gun.transform, new Vector3(0.06f, 0.06f, 0.5f), new Vector3(0, 0, 0.2f), dark);
            MakeCube("Body", gun.transform, new Vector3(0.1f, 0.12f, 0.22f), Vector3.zero, dark);
            MakeCube("Grip", gun.transform, new Vector3(0.08f, 0.2f, 0.08f), new Vector3(0, -0.15f, -0.05f), dark);
            gunModel = gun;
        }

        static void MakeCube(string name, Transform parent, Vector3 scale, Vector3 localPos, Color c)
        {
            var go = GameObject.CreatePrimitive(PrimitiveType.Cube);
            go.name = name;
            go.transform.SetParent(parent, false);
            go.transform.localScale = scale;
            go.transform.localPosition = localPos;
            var mr = go.GetComponent<Renderer>();
            mr.sharedMaterial = new Material(Shader.Find("Standard")) { color = c };
        }
    }
}
