using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Moq;
using NetworkMonitor.Connection;
using NetworkMonitor.Objects;
using NetworkMonitor.Objects.Repository;
using NetworkMonitor.Objects.ServiceMessage;
using NetworkMonitor.Processor.Services;
using NetworkMonitor.Security;
using Xunit;

[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class RabbitPasswordLifecycleCollection
{
    public const string Name = "RabbitPasswordLifecycle";
}

[Collection(RabbitPasswordLifecycleCollection.Name)]
public class RabbitPasswordLifecycleIntegrationTest
{
    private const string InitialRabbitPassword = "test12";
    private const string InitialRabbitUserName = "usersetup";
    private const string OAuthRabbitUserName = "84ab1c49-e8f2-4bb0-b347-06a3713c4798";
    private const string OAuthRabbitPassword = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.payload.signature";

    private sealed class DummyConnectFactory : IConnectFactory
    {
        public INetConnect GetNetConnectObj(MonitorPingInfo monitorPingInfo, PingParams pingParams)
            => new DummyNetConnect(monitorPingInfo);

        public void UpdateNetConnectionInfo(INetConnect netConnect, MonitorPingInfo monitorPingInfo, PingParams? pingParams = null)
        {
            netConnect.IsEnabled = monitorPingInfo.Enabled;
            if (netConnect.MpiStatic != null)
            {
                netConnect.MpiStatic.Enabled = monitorPingInfo.Enabled;
                netConnect.MpiStatic.EndPointType = monitorPingInfo.EndPointType;
            }
        }
    }

    private sealed class DummyNetConnect : INetConnect
    {
        public DummyNetConnect(MonitorPingInfo monitorPingInfo)
        {
            MpiStatic = new MPIStatic
            {
                MonitorIPID = monitorPingInfo.MonitorIPID,
                EndPointType = monitorPingInfo.EndPointType,
                Enabled = monitorPingInfo.Enabled
            };
            MpiConnect = new MPIConnect();
            Cts = new CancellationTokenSource();
            IsEnabled = monitorPingInfo.Enabled;
        }

        public ushort RoundTrip { get; set; }
        public uint PiID { get; set; }
        public bool IsLongRunning { get; set; }
        public bool IsRunning { get; set; }
        public bool IsQueued { get; set; }
        public bool IsEnabled { get; set; }
        public MPIConnect MpiConnect { get; set; }
        public MPIStatic MpiStatic { get; set; }
        public CancellationTokenSource Cts { get; set; }
        public Task Connect() => Task.CompletedTask;
        public void PostConnect() { }
        public void PreConnect() { }
    }

    [Fact]
    public async Task RabbitPassword_Flows_Through_OAuth_SetAuthKey_Persist_And_Restart()
    {
        var originalRabbitEnv = Environment.GetEnvironmentVariable("RabbitPassword");
        var originalAuthEnv = Environment.GetEnvironmentVariable("AuthKey");
        var tempDir = Path.Combine(Path.GetTempPath(), $"rabbit-pass-flow-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);

        try
        {
            var envPath = Path.Combine(tempDir, ".env");
            File.WriteAllText(envPath, $"RabbitPassword={InitialRabbitPassword}{Environment.NewLine}AuthKey=bootstrap-auth{Environment.NewLine}");
            WriteInitialAppSettings(Path.Combine(tempDir, "appsettings.json"), envPath);

            var config = BuildConfig(tempDir);
            var fileRepo = new FileRepo(isRunningOnMauiAndroid: false, prefixPath: tempDir);
            var envStore = new EnvFileStore(envPath);
            envStore.LoadIntoProcess();

            var loggerFactory = LoggerFactory.Create(builder => builder.SetMinimumLevel(LogLevel.Debug));
            var protectedConfigManager = new ProtectedConfigManager(
                config,
                envStore,
                fileRepo,
                loggerFactory.CreateLogger<ProtectedConfigManager>());

            var netConfig = new NetConnectConfig(config, tempDir);
            Assert.Equal(InitialRabbitPassword, netConfig.RabbitPassword);
            Assert.Equal(InitialRabbitUserName, netConfig.LocalSystemUrl.RabbitUserName);

            // Simulate OAuth result applying a new Rabbit identity and password.
            var updatedSystemUrl = CloneSystemUrl(netConfig.LocalSystemUrl);
            updatedSystemUrl.RabbitUserName = OAuthRabbitUserName;
            updatedSystemUrl.RabbitPassword = OAuthRabbitPassword;
            await netConfig.SetLocalSystemUrlAsync(updatedSystemUrl);

            Assert.Equal(OAuthRabbitPassword, netConfig.RabbitPassword);
            Assert.Equal(OAuthRabbitPassword, netConfig.LocalSystemUrl.RabbitPassword);
            Assert.Equal(OAuthRabbitUserName, netConfig.LocalSystemUrl.RabbitUserName);

            var rabbitRepoMock = CreateRabbitRepoMock();
            var processor = new MonitorPingProcessor(
                loggerFactory.CreateLogger<MonitorPingProcessor>(),
                netConfig,
                new DummyConnectFactory(),
                fileRepo,
                rabbitRepoMock.Object,
                new LocalProcessorStates(),
                protectedConfigManager);

            var setAuthResult = await processor.SetAuthKey(new ProcessorInitObj
            {
                AuthKey = "v3:service-auth-key",
                PingParams = new PingParams { Timeout = 1000, AlertThreshold = 1, HostLimit = 1 },
                MonitorIPs = new List<MonitorIP>()
            });

            Assert.True(setAuthResult.Success, setAuthResult.Message);
            Assert.Equal(OAuthRabbitPassword, netConfig.RabbitPassword);
            Assert.Equal(OAuthRabbitPassword, netConfig.LocalSystemUrl.RabbitPassword);
            Assert.Equal(OAuthRabbitPassword, ReadEnvValue(envPath, "RabbitPassword"));

            var appsettingsPath = Path.Combine(tempDir, "appsettings.json");
            Assert.Equal(".env", ReadJsonPath(appsettingsPath, "RabbitPassword"));
            Assert.Equal(".env", ReadJsonPath(appsettingsPath, "LocalSystemUrl:RabbitPassword"));
            Assert.Equal(OAuthRabbitUserName, ReadJsonPath(appsettingsPath, "LocalSystemUrl:RabbitUserName"));

            // Simulate full restart and bootstrap sequence.
            Environment.SetEnvironmentVariable("RabbitPassword", null);
            Environment.SetEnvironmentVariable("AuthKey", null);
            envStore.LoadIntoProcess();

            var restartedConfig = BuildConfig(tempDir);
            var restartedNetConfig = new NetConnectConfig(restartedConfig, tempDir);

            Assert.Equal(OAuthRabbitPassword, restartedNetConfig.RabbitPassword);
            Assert.Equal(OAuthRabbitPassword, restartedNetConfig.LocalSystemUrl.RabbitPassword);
            Assert.Equal(OAuthRabbitUserName, restartedNetConfig.LocalSystemUrl.RabbitUserName);
        }
        finally
        {
            Environment.SetEnvironmentVariable("RabbitPassword", originalRabbitEnv);
            Environment.SetEnvironmentVariable("AuthKey", originalAuthEnv);
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    private static Mock<IRabbitRepo> CreateRabbitRepoMock()
    {
        var rabbitRepoMock = new Mock<IRabbitRepo>();
        rabbitRepoMock.SetupAllProperties();
        rabbitRepoMock.Setup(r => r.PublishAsync(It.IsAny<string>(), It.IsAny<object>(), It.IsAny<string>()))
            .Returns(Task.CompletedTask);
        rabbitRepoMock.Setup(r => r.PublishAsync(It.IsAny<string>(), It.IsAny<ProcessorInitObj>(), It.IsAny<string>()))
            .Returns(Task.CompletedTask);
        rabbitRepoMock.Setup(r => r.GetExchangeType(It.IsAny<string>()))
            .Returns("fanout");
        rabbitRepoMock.Setup(r => r.ConnectAndSetUp())
            .ReturnsAsync(new ResultObj { Success = true, Message = "connected" });
        rabbitRepoMock.Setup(r => r.ShutdownRepo())
            .ReturnsAsync(new ResultObj { Success = true, Message = "stopped" });
        rabbitRepoMock.Setup(r => r.Shutdown())
            .Returns(Task.CompletedTask);
        return rabbitRepoMock;
    }

    private static IConfigurationRoot BuildConfig(string basePath)
        => new ConfigurationBuilder()
            .SetBasePath(basePath)
            .AddJsonFile("appsettings.json", optional: false, reloadOnChange: false)
            .Build();

    private static SystemUrl CloneSystemUrl(SystemUrl source)
        => new SystemUrl
        {
            ExternalUrl = source.ExternalUrl,
            IPAddress = source.IPAddress,
            RabbitHostName = source.RabbitHostName,
            RabbitPort = source.RabbitPort,
            RabbitInstanceName = source.RabbitInstanceName,
            RabbitUserName = source.RabbitUserName,
            RabbitPassword = source.RabbitPassword,
            RabbitVHost = source.RabbitVHost,
            MaxLoad = source.MaxLoad,
            MaxRuntime = source.MaxRuntime,
            UseTls = source.UseTls,
            RequirePublisherUserId = source.RequirePublisherUserId,
            Country = source.Country,
            Region = source.Region,
            AndroidVersion = source.AndroidVersion,
            AndroidSdkLevel = source.AndroidSdkLevel,
            LegacyAndroidRootCertPath = source.LegacyAndroidRootCertPath,
            LegacyIntermediateUrl = source.LegacyIntermediateUrl
        };

    private static void WriteInitialAppSettings(string path, string envPath)
    {
        var appsettings = """
{
  "EnvPath": "__ENV_PATH__",
  "AppID": "install-app",
  "AuthKey": ".env",
  "RabbitPassword": ".env",
  "LocalSystemUrl": {
    "ExternalUrl": "bootstrap.local",
    "IPAddress": "127.0.0.1",
    "RabbitHostName": "localhost",
    "RabbitPort": 5672,
    "RabbitInstanceName": "monitorProcessorBootstrap",
    "RabbitUserName": "usersetup",
    "RabbitPassword": ".env",
    "RabbitVHost": "/vhostuser",
    "UseTls": true,
    "MaxLoad": 1500,
    "MaxRuntime": 60
  }
}
""".Replace("__ENV_PATH__", EscapeForJson(envPath));

        File.WriteAllText(path, appsettings);
    }

    private static string EscapeForJson(string value) => value.Replace("\\", "\\\\");

    private static string? ReadJsonPath(string jsonPath, string path)
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(jsonPath));
        JsonElement current = doc.RootElement;
        foreach (var part in path.Split(':'))
        {
            if (!current.TryGetProperty(part, out var next))
            {
                return null;
            }
            current = next;
        }

        return current.ValueKind switch
        {
            JsonValueKind.String => current.GetString(),
            JsonValueKind.Null => null,
            _ => current.ToString()
        };
    }

    private static string? ReadEnvValue(string envPath, string key)
    {
        foreach (var line in File.ReadAllLines(envPath))
        {
            if (string.IsNullOrWhiteSpace(line)) continue;
            var trimmed = line.TrimStart();
            if (trimmed.StartsWith('#') || trimmed.StartsWith(';')) continue;
            var separatorIndex = line.IndexOf('=');
            if (separatorIndex <= 0) continue;

            var currentKey = line.Substring(0, separatorIndex).Trim();
            if (!string.Equals(currentKey, key, StringComparison.Ordinal))
            {
                continue;
            }

            var value = line.Substring(separatorIndex + 1).Trim();
            if (value.StartsWith("\"", StringComparison.Ordinal) && value.EndsWith("\"", StringComparison.Ordinal) && value.Length >= 2)
            {
                value = value.Substring(1, value.Length - 2).Replace("\\\"", "\"").Replace("\\\\", "\\");
            }

            return value;
        }

        return null;
    }
}
