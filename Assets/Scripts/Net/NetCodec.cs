using System;
using System.Text;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace Jupiter2011
{
    /// <summary>JSON encode/decode helpers for the Room message protocol (camelCase, UTF-8).</summary>
    public static class NetCodec
    {
        static readonly JsonSerializerSettings Camel = new JsonSerializerSettings
        {
            ContractResolver = new Newtonsoft.Json.Serialization.CamelCasePropertyNamesContractResolver(),
            NullValueHandling = NullValueHandling.Ignore,
        };

        public static byte[] Encode(object value) =>
            Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(value, Formatting.None, Camel));

        public static JObject Decode(byte[] data)
        {
            if (data == null || data.Length == 0) return new JObject();
            try { return JObject.Parse(Encoding.UTF8.GetString(data)); }
            catch { return new JObject(); }
        }

        public static string ToJson(object value) => JsonConvert.SerializeObject(value, Formatting.None, Camel);
    }
}
