using UnityEngine;

namespace Jupiter2011
{
    public static class Fonts
    {
        static Font builtin;
        public static Font Get()
        {
            if (builtin == null)
            {
                builtin = Resources.Load<Font>("game_font");
                if (builtin == null)
                    builtin = Resources.GetBuiltinResource<Font>("LegacyRuntime.ttf");
            }
            return builtin;
        }
    }
}
