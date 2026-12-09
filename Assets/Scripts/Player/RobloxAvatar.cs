using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// Builds a Roblox-style blocky avatar (ellipsoid head + cube body/limbs) from primitives,
    /// with per-class colors, hair, and the Builda avatar texture on the face.
    /// </summary>
    public sealed class RobloxAvatar : MonoBehaviour
    {
        public Transform Head { get; private set; }
        public Transform Body { get; private set; }
        public Transform ArmL { get; private set; }
        public Transform ArmR { get; private set; }
        public Transform LegL { get; private set; }
        public Transform LegR { get; private set; }

        public void Build(int classId, Texture2D faceTexture)
        {
            var color = JupiterConfig.ClassColors[Mathf.Clamp(classId, 0, JupiterConfig.ClassCount - 1)];

            Head = Box("Head", new Vector3(0.6f, 0.65f, 0.55f), new Vector3(0, 1.45f, 0), SkinColor());
            Head.localScale = new Vector3(0.9f, 1f, 0.85f); // ellipsoid impression

            // Face quad with avatar texture on the front of the head.
            var face = GameObject.CreatePrimitive(PrimitiveType.Quad);
            face.name = "Face";
            face.transform.SetParent(Head, false);
            face.transform.localPosition = new Vector3(0, 0, 0.28f);
            face.transform.localRotation = Quaternion.identity;
            face.transform.localScale = new Vector3(0.5f, 0.5f, 1f);
            ApplyFaceTexture(face, faceTexture);

            Body = Box("Body", new Vector3(0.6f, 0.6f, 0.3f), new Vector3(0, 0.85f, 0), color);
            ArmL = Box("ArmL", new Vector3(0.25f, 0.6f, 0.25f), new Vector3(-0.42f, 0.85f, 0), color);
            ArmR = Box("ArmR", new Vector3(0.25f, 0.6f, 0.25f), new Vector3(0.42f, 0.85f, 0), color);
            LegL = Box("LegL", new Vector3(0.25f, 0.55f, 0.25f), new Vector3(-0.18f, 0.28f, 0), color);
            LegR = Box("LegR", new Vector3(0.25f, 0.55f, 0.25f), new Vector3(0.18f, 0.28f, 0), color);

            BuildHair(classId);
        }

        void BuildHair(int classId)
        {
            // Simple geometric hair approximations.
            Color hairColor;
            switch (classId)
            {
                case 0: hairColor = Color.black; break;            // crew cut
                case 1: hairColor = new Color(0.85f, 0.7f, 0.35f); break; // blond mid-length
                case 2: hairColor = new Color(0.4f, 0.25f, 0.15f); break; // brown + beard
                case 3: hairColor = new Color(0.4f, 0.28f, 0.15f); break; // brown fluffy
                default: hairColor = new Color(0.3f, 0.2f, 0.1f); break; // dark brown + brim
            }

            var hair = Box("Hair", new Vector3(0.62f, 0.18f, 0.57f), new Vector3(0, 0.12f, 0), hairColor);
            hair.SetParent(Head, false);
            hair.localPosition = new Vector3(0, 0.18f, 0);

            if (classId == 1)
            {
                var back = Box("HairBack", new Vector3(0.6f, 0.35f, 0.55f), new Vector3(0, -0.2f, -0.1f), hairColor);
                back.SetParent(Head, false);
                back.localPosition = new Vector3(0, -0.1f, -0.25f);
            }
            if (classId == 2)
            {
                var beard = Box("Beard", new Vector3(0.4f, 0.15f, 0.1f), new Vector3(0, -0.25f, 0.28f), hairColor);
                beard.SetParent(Head, false);
            }
            if (classId == 4)
            {
                var brim = GameObject.CreatePrimitive(PrimitiveType.Cylinder);
                brim.name = "Brim";
                brim.transform.SetParent(Head, false);
                brim.transform.localPosition = new Vector3(0, 0.16f, 0.05f);
                brim.transform.localScale = new Vector3(0.75f, 0.04f, 0.75f);
                SetColor(brim, hairColor);
            }
        }

        static Transform Box(string name, Vector3 size, Vector3 pos, Color color)
        {
            var go = GameObject.CreatePrimitive(PrimitiveType.Cube);
            go.name = name;
            go.transform.localScale = size;
            go.transform.position = pos;
            SetColor(go, color);
            return go.transform;
        }

        static void SetColor(GameObject go, Color c)
        {
            var mr = go.GetComponent<Renderer>();
            if (mr == null) return;
            var mat = new Material(Shader.Find("Standard")) { color = c };
            mr.sharedMaterial = mat;
        }

        static Color SkinColor() => new Color(0.9f, 0.75f, 0.6f);

        static void ApplyFaceTexture(GameObject face, Texture2D tex)
        {
            var mr = face.GetComponent<Renderer>();
            if (mr == null) return;
            var mat = new Material(Shader.Find("Unlit/Texture"));
            if (tex != null) mat.mainTexture = tex;
            mr.sharedMaterial = mat;
        }

        /// <summary>Update the face texture at runtime once the avatar has loaded.</summary>
        public void SetFace(Texture2D tex)
        {
            if (Head == null) return;
            var face = Head.Find("Face");
            if (face != null) ApplyFaceTexture(face.gameObject, tex);
        }

        /// <summary>Simple walk animation: swing arms/legs back and forth.</summary>
        public void Animate(float speed, float time)
        {
            if (ArmL == null) return;
            float swing = Mathf.Sin(time * (4f + speed * 6f)) * Mathf.Clamp01(speed) * 35f;
            ArmL.localRotation = Quaternion.Euler(swing, 0, 0);
            ArmR.localRotation = Quaternion.Euler(-swing, 0, 0);
            LegL.localRotation = Quaternion.Euler(-swing, 0, 0);
            LegR.localRotation = Quaternion.Euler(swing, 0, 0);
        }
    }
}
