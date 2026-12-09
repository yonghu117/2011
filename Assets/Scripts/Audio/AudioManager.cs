using UnityEngine;

namespace Jupiter2011
{
    /// <summary>Lightweight audio manager using generated procedural clips (no external assets needed).</summary>
    public sealed class AudioManager : MonoBehaviour
    {
        public static AudioManager Instance { get; private set; }
        AudioSource source;

        void Awake()
        {
            Instance = this;
            source = gameObject.AddComponent<AudioSource>();
            source.playOnAwake = false;
            source.spatialBlend = 0f;
        }

        public void Play(string key)
        {
            if (source == null) return;
            AudioClip clip = Generate(key);
            if (clip != null) source.PlayOneShot(clip, 0.6f);
        }

        public void OnPhase(int phase)
        {
            // Ambience per phase could be a looped clip; kept procedural and minimal.
        }

        AudioClip Generate(string key)
        {
            int samples = 44100 / 4;
            var data = new float[samples];
            float freq = key switch
            {
                "key_spawn" => 180f,
                "task_done" => 880f,
                "player_down" => 120f,
                "revive" => 660f,
                "blackout" => 90f,
                "guard" => 300f,
                "victory" => 523f,
                "defeat" => 110f,
                _ => 440f,
            };
            for (int i = 0; i < samples; i++)
                data[i] = Mathf.Sin(2f * Mathf.PI * freq * i / 44100f) * Mathf.Exp(-i / (samples * 0.2f));
            var clip = AudioClip.Create(key, samples, 1, 44100, false);
            clip.SetData(data, 0);
            return clip;
        }
    }
}
