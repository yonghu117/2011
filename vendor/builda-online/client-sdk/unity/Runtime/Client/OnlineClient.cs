using System;

namespace Cysj.Online
{
    /// <summary>Creates Sessions and realtime Sockets; does not handle platform account login.</summary>
    public sealed class OnlineClient
    {
        public OnlineClient(OnlineClientConfig config)
        {
            Config = config ?? throw new ArgumentNullException(nameof(config));
            if (string.IsNullOrWhiteSpace(config.GatewayUrl) || string.IsNullOrWhiteSpace(config.GameId) ||
                string.IsNullOrWhiteSpace(config.DefaultQueueName))
                throw new ArgumentException("GatewayUrl, GameId, and DefaultQueueName must not be empty", nameof(config));
            if (config.GatewayConnectTimeout <= TimeSpan.Zero || config.GatewayRecoveryConnectTimeout <= TimeSpan.Zero ||
                config.RequestTimeout <= TimeSpan.Zero || config.GatewayRecoveryAttempts < 1 || config.GatewayRecoveryAttempts > 5)
                throw new ArgumentOutOfRangeException(nameof(config), "Gateway timeout must be positive and recovery attempts must be between 1 and 5");
        }

        public OnlineClientConfig Config { get; }

        /// <summary>Restores an in-memory Session from the short-lived token provided by the Builda host.</summary>
        public OnlineSession RestoreSession(string runtimeToken)
        {
            if (string.IsNullOrWhiteSpace(runtimeToken)) throw new ArgumentException("runtime token must not be empty", nameof(runtimeToken));
            return new OnlineSession(runtimeToken);
        }

        /// <summary>Creates a realtime Socket that is not yet connected to the Gateway.</summary>
        public OnlineSocket CreateSocket() => new OnlineSocket(Config);
    }
}
