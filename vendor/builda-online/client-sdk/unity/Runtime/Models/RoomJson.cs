using System;
using System.Text;
using Newtonsoft.Json;

namespace Cysj.Online
{
    /// <summary>Converts between raw Room binary messages and UTF-8 JSON.</summary>
    public static class RoomJson
    {
        /// <summary>Serializes an object into compact UTF-8 JSON.</summary>
        public static byte[] Encode(object value)
        {
            return Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(value, Formatting.None));
        }

        /// <summary>Deserializes UTF-8 JSON into a user-specified type; business code must still validate field semantics.</summary>
        public static T Decode<T>(byte[] payload)
        {
            if (payload == null) throw new ArgumentNullException(nameof(payload));
            return JsonConvert.DeserializeObject<T>(Encoding.UTF8.GetString(payload));
        }
    }
}
