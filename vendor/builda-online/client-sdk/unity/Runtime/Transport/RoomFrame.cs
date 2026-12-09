using System;
using System.Text;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Represents a Room binary frame already decoded from the actual DataChannel.</summary>
    internal sealed class RoomFrame
    {
        internal string Type { get; set; } = string.Empty;
        internal long Sequence { get; set; }
        internal byte[] Payload { get; set; } = Array.Empty<byte>();
    }

    /// <summary>Encodes and decodes the CYR1 Room binary frame, identical across clients.</summary>
    internal static class RoomFrameCodec
    {
        private static readonly byte[] Magic = { 0x43, 0x59, 0x52, 0x31 };
        private const int HeaderLength = 14;
        private const int MaxFrameLength = 65535;

        internal static byte[] Encode(string type, long sequence, byte[] payload)
        {
            var typeBytes = Encoding.UTF8.GetBytes(type ?? string.Empty);
            if (typeBytes.Length == 0 || typeBytes.Length > ushort.MaxValue || sequence < 0)
                throw new OnlineException("ROOM_FRAME_INVALID", "Room binary frame field is invalid");
            payload = payload ?? Array.Empty<byte>();
            if ((long)HeaderLength + typeBytes.Length + payload.Length > MaxFrameLength)
                throw new OnlineException("ROOM_FRAME_TOO_LARGE", "Room binary frame exceeds 65535 bytes");
            var frame = new byte[HeaderLength + typeBytes.Length + payload.Length];
            Buffer.BlockCopy(Magic, 0, frame, 0, Magic.Length);
            frame[4] = (byte)(typeBytes.Length >> 8);
            frame[5] = (byte)typeBytes.Length;
            var value = unchecked((ulong)sequence);
            for (var index = 0; index < 8; index++) frame[6 + index] = (byte)(value >> ((7 - index) * 8));
            Buffer.BlockCopy(typeBytes, 0, frame, HeaderLength, typeBytes.Length);
            Buffer.BlockCopy(payload, 0, frame, HeaderLength + typeBytes.Length, payload.Length);
            return frame;
        }

        internal static RoomFrame Decode(byte[] frame)
        {
            if (frame == null || frame.Length < HeaderLength) throw new FormatException("Room binary frame header is invalid");
            for (var index = 0; index < Magic.Length; index++)
                if (frame[index] != Magic[index]) throw new FormatException("Room binary frame header is invalid");
            var typeLength = (frame[4] << 8) | frame[5];
            var payloadOffset = HeaderLength + typeLength;
            if (typeLength == 0 || payloadOffset > frame.Length) throw new FormatException("Room binary frame length is invalid");
            ulong sequence = 0;
            for (var index = 0; index < 8; index++) sequence = (sequence << 8) | frame[6 + index];
            if (sequence > long.MaxValue) throw new FormatException("Room message sequence exceeds the supported range");
            var payload = new byte[frame.Length - payloadOffset];
            Buffer.BlockCopy(frame, payloadOffset, payload, 0, payload.Length);
            return new RoomFrame { Type = Encoding.UTF8.GetString(frame, HeaderLength, typeLength), Sequence = (long)sequence, Payload = payload };
        }

        internal static byte[] EncodeJson(JToken payload) => RoomJson.Encode(payload ?? new JObject());

        internal static JObject DecodeJson(byte[] payload)
        {
            if (payload == null || payload.Length == 0) return new JObject();
            return RoomJson.Decode<JObject>(payload);
        }
    }
}
