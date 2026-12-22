using System;

namespace NetworkMonitor.Objects.Repository
{
    internal static class BootstrapSetup
    {
        public const string BootstrapAppId = "usersetup";

        public static bool IsBootstrapAppId(string? appId)
        {
            if (string.IsNullOrWhiteSpace(appId))
            {
                return false;
            }

            string value = appId.Trim();
            return string.Equals(value, BootstrapAppId, StringComparison.OrdinalIgnoreCase) ||
                value.StartsWith(BootstrapAppId + "-", StringComparison.OrdinalIgnoreCase) ||
                value.EndsWith("-" + BootstrapAppId, StringComparison.OrdinalIgnoreCase);
        }

        public static bool IsBootstrapAuthKey(string? authKey)
        {
            return string.IsNullOrWhiteSpace(authKey) ||
                string.Equals(authKey.Trim(), "none", StringComparison.OrdinalIgnoreCase);
        }

        public static bool IsBootstrap(string? appId, string? authKey)
        {
            return IsBootstrapAppId(appId) || IsBootstrapAuthKey(authKey);
        }
    }
}
