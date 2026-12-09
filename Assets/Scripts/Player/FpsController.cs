using UnityEngine;

namespace Jupiter2011
{
    /// <summary>
    /// First-person movement and look. Supports mouse/keyboard (desktop) and a two-zone touch
    /// scheme (left half = move joystick, right half = look drag) for the mobile Builda App.
    /// Reports position to GameFlow for the Room (client-simulated, Room-validated movement).
    /// </summary>
    [RequireComponent(typeof(CharacterController))]
    public sealed class FpsController : MonoBehaviour
    {
        public float walkSpeed = 4.5f;
        public float sprintSpeed = 7.5f;
        public float lookSensitivity = 2.5f;
        public Camera cam;
        public Transform armsRoot; // local arms + weapon parent (child of camera)

        CharacterController cc;
        float pitch;
        Vector2 moveInput;
        Vector2 lookDelta;
        Vector2 touchMoveOrigin;
        bool touchingMove;
        int moveTouchId = -1;
        int lookTouchId = -1;

        void Awake()
        {
            cc = GetComponent<CharacterController>();
            cc.height = 1.7f;
            cc.center = new Vector3(0, 0.85f, 0);
            if (cam == null) cam = Camera.main;
            if (cam != null)
            {
                cam.fieldOfView = 75f;
                cam.transform.SetParent(transform, false);
                cam.transform.localPosition = new Vector3(0, 1.7f, 0);
                cam.transform.localRotation = Quaternion.identity;
                if (armsRoot != null) armsRoot.SetParent(cam.transform, false);
            }
        }

        void Update()
        {
            ReadDesktop();
            ReadTouch();
            Rotate();
            Move();
        }

        void ReadDesktop()
        {
            float mx = Input.GetAxisRaw("Mouse X") * lookSensitivity;
            float my = Input.GetAxisRaw("Mouse Y") * lookSensitivity;
            lookDelta += new Vector2(mx, my);

            float h = Input.GetAxisRaw("Horizontal");
            float v = Input.GetAxisRaw("Vertical");
            moveInput = new Vector2(h, v);
            if (Input.GetKey(KeyCode.LeftShift)) moveInput *= 1.6f;
        }

        void ReadTouch()
        {
            for (int i = 0; i < Input.touchCount; i++)
            {
                var t = Input.GetTouch(i);
                bool left = t.position.x < Screen.width * 0.5f;
                if (left)
                {
                    if (t.phase == TouchPhase.Began && moveTouchId < 0)
                    {
                        moveTouchId = t.fingerId;
                        touchMoveOrigin = t.position;
                        touchingMove = true;
                    }
                    else if (t.fingerId == moveTouchId)
                    {
                        if (t.phase == TouchPhase.Ended || t.phase == TouchPhase.Canceled)
                        {
                            moveTouchId = -1; touchingMove = false; moveInput = Vector2.zero;
                        }
                        else
                        {
                            Vector2 delta = t.position - touchMoveOrigin;
                            float dead = Screen.height * 0.04f;
                            moveInput = delta.magnitude > dead
                                ? Vector2.ClampMagnitude(delta / (Screen.height * 0.2f), 1f)
                                : Vector2.zero;
                        }
                    }
                }
                else
                {
                    if (t.phase == TouchPhase.Began && lookTouchId < 0)
                        lookTouchId = t.fingerId;
                    else if (t.fingerId == lookTouchId)
                    {
                        if (t.phase == TouchPhase.Moved)
                            lookDelta += t.deltaPosition * lookSensitivity * 0.15f;
                        else if (t.phase == TouchPhase.Ended || t.phase == TouchPhase.Canceled)
                            lookTouchId = -1;
                    }
                }
            }
        }

        void Rotate()
        {
            transform.Rotate(0, lookDelta.x, 0);
            pitch = Mathf.Clamp(pitch - lookDelta.y, -85f, 85f);
            if (cam != null) cam.transform.localRotation = Quaternion.Euler(pitch, 0, 0);
            lookDelta = Vector2.zero;
        }

        void Move()
        {
            Vector3 dir = transform.TransformDirection(new Vector3(moveInput.x, 0, moveInput.y));
            float speed = moveInput.magnitude > 0.9f ? sprintSpeed : walkSpeed;
            cc.SimpleMove(dir * speed);
            if (GameFlow.Instance != null)
                GameFlow.Instance.SendMove(transform.position, transform.eulerAngles.y);
        }

        public float CurrentSpeed => cc != null && cc.velocity.sqrMagnitude > 0.1f ? 1f : 0f;
    }
}
