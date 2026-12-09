using UnityEngine;

namespace Jupiter2011
{
    /// <summary>World object the player can interact with (station task / blackout step).</summary>
    public sealed class Interactable : MonoBehaviour
    {
        public int taskId;   // 0..4 station task, or 0..3 blackout step
        public string label = "";

        public void Interact() => GameFlow.Instance?.TaskInteract(taskId);
    }

    /// <summary>Raycasts from the local camera for nearby Interactables and fires them.</summary>
    public sealed class Interactor : MonoBehaviour
    {
        public Camera cam;
        public float range = 3f;

        Interactable current;

        void Update()
        {
            if (cam == null) return;
            current = null;
            if (Physics.Raycast(cam.ViewportPointToRay(new Vector3(0.5f, 0.5f, 0)), out var hit, range))
            {
                current = hit.collider.GetComponentInParent<Interactable>();
            }

            if (UIRoot.Instance != null)
                UIRoot.Instance.SetInteractPrompt(current != null
                    ? $"[E] {current.label}"
                    : "");

            if (current != null && (Input.GetKeyDown(KeyCode.E) || InteractTap))
            {
                current.Interact();
            }
        }

        public bool InteractTap; // set by a UI button
    }
}
