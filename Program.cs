using System;
using System.IO;
using System.Threading.Tasks;
using Microsoft.Extensions.Configuration;
using NetworkMonitor.Connection;
using NetworkMonitor.Objects.Factory;
using NetworkMonitor.Objects.Repository;
using NetworkMonitor.Objects.Repository.Helpers;
using NetworkMonitor.Objects.ServiceMessage;
using NetworkMonitor.Processor.Services;
using NetworkMonitor.Utils.Helpers;
using NetworkMonitor.Objects;
using Microsoft.Extensions.Logging;
using System.Diagnostics;
using System.Collections.Generic;
using NetworkMonitor.Security;
using System.Globalization;
using System.Threading;
using System.Runtime.InteropServices;

namespace NetworkMonitor.Processor
{
    class Program
    {
#pragma warning disable CS8618
        private static ConnectFactory _connectFactory;
        private static ICmdProcessorProvider _cmdProcessorProvider;
        private static IConnectProvider _connectProvider;
        private static MonitorPingProcessor _monitorPingProcessor;
#pragma warning restore CS8618

        static async Task Main(string[] args)
        {
            Console.WriteLine("Start");
            using var shutdownCts = new CancellationTokenSource();
#if !ANDROID && !WINDOWS
            using var sigTermRegistration = PosixSignalRegistration.Create(PosixSignal.SIGTERM, context =>
            {
                context.Cancel = true;
                shutdownCts.Cancel();
            });
            using var sigIntRegistration = PosixSignalRegistration.Create(PosixSignal.SIGINT, context =>
            {
                context.Cancel = true;
                shutdownCts.Cancel();
            });
#endif

#if !ANDROID
            Console.CancelKeyPress += (o, e) =>
            {
                e.Cancel = true;
                shutdownCts.Cancel();
            };
#endif

            IConfiguration config;
            var stateDirectory = "./state";
            var stateDirAppSettings = Path.Combine(stateDirectory, "appsettings.json");

            if (File.Exists(stateDirAppSettings))
            {
                config = new ConfigurationBuilder()
                    .AddJsonFile(stateDirAppSettings, optional: false, reloadOnChange: false)
                    .AddEnvironmentVariables()
                    .AddCommandLine(args)
                    .Build();
            }
            else
            {
                config = new ConfigurationBuilder()
                    .AddJsonFile("appsettings.json", optional: false, reloadOnChange: false)
                    .AddEnvironmentVariables()
                    .AddCommandLine(args)
                    .Build();
            }

            using var loggerFactory = LoggerFactory.Create(builder =>
            {
                builder
                    .AddConfiguration(config.GetSection("Logging"))
                    .AddSimpleConsole(options =>
                    {
                        options.TimestampFormat = "yyyy-MM-dd HH:mm:ss ";
                        options.IncludeScopes = true;
                    });
            });

            var logger = loggerFactory.CreateLogger<Program>();
            var envPath = config["EnvPath"];
            if (string.IsNullOrWhiteSpace(envPath))
            {
                envPath = Path.Combine(stateDirectory, ".env");
            }

            var envStore = new EnvFileStore(envPath, loggerFactory.CreateLogger<EnvFileStore>());
            envStore.LoadIntoProcess();
            // GetConfigHelper.Initialize(config, loggerFactory.CreateLogger<GetConfigHelper>());

            string appDataDirectory;
            if (string.Equals(GetConfigHelper.GetEnv("DOTNET_RUNNING_IN_CONTAINER", ""), "true", StringComparison.OrdinalIgnoreCase))
            {
                appDataDirectory = "";
            }
            else
            {
                appDataDirectory = Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData);
            }

            var netConfig = new NetConnectConfig(config, appDataDirectory);
            netConfig.PType = ProcessorBuildMetadata.ReadPType(typeof(Program).Assembly);
            logger.LogInformation("Processor build type: {PType}",
                string.IsNullOrEmpty(netConfig.PType) ? "unspecified" : netConfig.PType);
            netConfig.OSPlatform = ResolveOSPlatform();
            using var bleListener = new BleAdvertisementListener(new PlatformBleAdvertisementSource());
            IConnectCycleLifecycle cycleLifecycle = new BleCycleCoordinator(bleListener);
            var fileRepo = new FileRepo(true, stateDirectory);
            var protectedConfigManager = new ProtectedConfigManager(config, envStore, fileRepo, loggerFactory.CreateLogger<ProtectedConfigManager>());

            try
            {
                var deviceContext = DeviceContextHelper.CaptureNetworkContext(loggerFactory.CreateLogger<Program>());
                deviceContext.CaptureSource = "processor";

                var envTown = GetConfigHelper.GetEnv("DEVICE_TOWN", "");
                if (!string.IsNullOrWhiteSpace(envTown))
                {
                    deviceContext.NearestTown = envTown;
                }

                if (TryParseEnvDouble("DEVICE_LAT", out var lat) && TryParseEnvDouble("DEVICE_LON", out var lon))
                {
                    deviceContext.HasGps = true;
                    deviceContext.Geo.Latitude = lat;
                    deviceContext.Geo.Longitude = lon;
                    deviceContext.Geo.Source = "env";
                    await DeviceContextHelper.EnrichWithReverseGeocodeAsync(deviceContext, lat, lon, logger).ConfigureAwait(false);
                }

                netConfig.DeviceContext = deviceContext;
                netConfig.MonitorLocation = DeviceContextHelper.BuildMonitorLocation(deviceContext, netConfig.MonitorLocation);
                await protectedConfigManager.PersistAndSaveAsync(netConfig, ProtectedConfigurationParameters.All).ConfigureAwait(false);
                logger.LogInformation("Persisted processor device context with monitor location {Location}", netConfig.MonitorLocation);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to initialize processor device context.");
            }


            // Seed default state
            fileRepo.CheckFileExistsWithCreateStringJsonZObject("ProcessorDataObj", new ProcessorDataObj(), logger);
            fileRepo.CheckFileExistsWithCreateJsonZObject("MonitorIPs", new List<MonitorIP>(), logger);
            fileRepo.CheckFileExistsWithCreateJsonZObject("PingParams", new PingParams
            {
                Timeout = 59000,
                AlertThreshold = 4,
                HostLimit = 10
            }, logger);

            var processorStates = new LocalProcessorStates();

            IRabbitRepo? rabbitRepo = null;
            IRabbitListener? rabbitListener = null;
            IBrowserHost? browserHost = null;
            var monitorPingProcessorShutdown = false;

            try
            {
                rabbitRepo = new RabbitRepo(loggerFactory.CreateLogger<RabbitRepo>(), netConfig);
                var resultRabbitRepo = await rabbitRepo.ConnectAndSetUp(shutdownCts.Token);
                if (!resultRabbitRepo.Success)
                {
                    logger.LogError(resultRabbitRepo.Message);
                    return;
                }
                logger.LogInformation(resultRabbitRepo.Message);

                // --- Web automation singletons ---
                ILaunchHelper launchHelper = new LaunchHelper();

                // NEW: one BrowserHost for the whole process
                browserHost = new BrowserHost(
                    launchHelper,
                    netConfig,
                    loggerFactory.CreateLogger<BrowserHost>()
                );
                // ---------------------------------

                _cmdProcessorProvider = new CmdProcessorProvider(
                   loggerFactory,
                   rabbitRepo,
                   netConfig,
                   browserHost,
                   bleListener
               );
                var resultCmdProcessorProvider = await _cmdProcessorProvider.Setup();

                _connectProvider = new ConnectProvider(
                    loggerFactory,
                    rabbitRepo,
                    netConfig,
                    browserHost,
                    _cmdProcessorProvider
                );
                var resultConnectProvider = await _connectProvider.Setup();

                // ConnectFactory (keep as-is unless you updated its ctor to also accept IBrowserHost)
                _connectFactory = new NetworkMonitor.Connection.ConnectFactory(
                    loggerFactory.CreateLogger<ConnectFactory>(),
                    netConfig: netConfig,
                    cmdProcessorProvider: _cmdProcessorProvider,
                     browserHost: browserHost,
                     connectProvider: _connectProvider
                );

                _ = _connectFactory.SetupChromium(netConfig);

                _monitorPingProcessor = new MonitorPingProcessor(
                    loggerFactory.CreateLogger<MonitorPingProcessor>(),
                    netConfig,
                    _connectFactory,
                    fileRepo,
                    rabbitRepo,
                    processorStates,
                    protectedConfigManager,
                    cycleLifecycle: cycleLifecycle
                );

                var securitySettingsStore = new ReadOnlyConfigurationSecurityStore(
                    config,
                    loggerFactory.CreateLogger<ReadOnlyConfigurationSecurityStore>());
                var brokerAgentIdentity = new BrokerAgentIdentity(
                    Path.Combine(stateDirectory, "broker-agent-key.pem"),
                    loggerFactory.CreateLogger<BrokerAgentIdentity>());
                var brokerLogger = loggerFactory.CreateLogger<BrokerAgentClient>();
                var brokerAgentClient = new BrokerAgentClient(
                    securitySettingsStore,
                    brokerAgentIdentity,
                    netConfig,
                    brokerLogger);
                async Task RegisterWithBrokerAfterAuthAsync()
                {
                    try
                    {
                        await brokerAgentClient.RegisterIfConfiguredAsync(null, shutdownCts.Token).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        brokerLogger.LogWarning(ex, "Broker agent registration failed after authentication; High sender auth will fail closed until registration succeeds.");
                    }
                }
                netConfig.OnAuthCompleteAsync += RegisterWithBrokerAfterAuthAsync;
                var localChatTrust = new InMemoryLocalChatTrustService();
                var senderAuthenticationVerifier = new HighSenderAuthenticationVerifier(
                    localChatTrust,
                    new BrokerSenderAuthenticationVerifier(brokerAgentClient),
                    netConfig,
                    loggerFactory.CreateLogger<HighSenderAuthenticationVerifier>());
                if (!ProcessorBootstrap.IsBootstrap(netConfig.AppID, netConfig.AuthKey))
                {
                    await brokerAgentClient.RegisterIfConfiguredAsync(
                        netConfig.LocalSystemUrl?.RabbitPassword ?? netConfig.RabbitPassword,
                        shutdownCts.Token).ConfigureAwait(false);
                }
                var sensitiveOperationGate = new SensitiveOperationGate(
                    securitySettingsStore,
                    senderAuthenticationVerifier,
                    new UnavailableApprovalPrompt(),
                    loggerFactory.CreateLogger<SensitiveOperationGate>());

                rabbitListener = new RabbitListener(
                    _monitorPingProcessor,
                    loggerFactory.CreateLogger<RabbitListener>(),
                    netConfig,
                    processorStates,
                    _cmdProcessorProvider,
                    _connectProvider,
                    sensitiveOperationGate: sensitiveOperationGate
                );

                var resultListener = await rabbitListener.Setup(shutdownCts.Token);
                if (!resultListener.Success)
                {
                    logger.LogError(resultListener.Message);
                    return;
                }
                logger.LogInformation(resultListener.Message);

                var result = await _monitorPingProcessor.Init(new ProcessorInitObj());
                if (!result.Success)
                {
                    logger.LogError(result.Message);
                    return;
                }
                logger.LogInformation(result.Message);

                processorStates.IsSetup = result.Success;
                await _monitorPingProcessor.RequestStartupHostConfigAsync();

                if (config["AuthDevice"] == "true")
                {
                    var authService = new AuthService(
                        loggerFactory.CreateLogger<AuthService>(),
                        netConfig,
                        rabbitRepo,
                        processorStates
                    );
                    await authService.InitializeAsync();
                    await authService.SendAuthRequestAsync();
                    await authService.PollForTokenAsync(shutdownCts.Token);
                }

                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, shutdownCts.Token);
                }
                catch (OperationCanceledException)
                {
                    logger.LogInformation("Processor agent shutdown requested.");
                }
            }
            finally
            {
                if (rabbitListener != null)
                {
                    try
                    {
                        await rabbitListener.Shutdown();
                    }
                    catch (Exception ex)
                    {
                        logger.LogError(ex, "Error shutting down RabbitListener.");
                    }
                }

                if (_monitorPingProcessor != null)
                {
                    try
                    {
                        await _monitorPingProcessor.OnStoppingAsync();
                        monitorPingProcessorShutdown = true;
                    }
                    catch (Exception ex)
                    {
                        logger.LogError(ex, "Error shutting down MonitorPingProcessor.");
                    }
                }

                if (rabbitRepo != null && !monitorPingProcessorShutdown)
                {
                    try
                    {
                        await rabbitRepo.Shutdown();
                    }
                    catch (Exception ex)
                    {
                        logger.LogError(ex, "Error shutting down RabbitRepo.");
                    }
                }

                if (browserHost != null)
                {
                    try
                    {
                        await browserHost.DisposeAsync();
                    }
                    catch (Exception ex)
                    {
                        logger.LogError(ex, "Error disposing BrowserHost.");
                    }
                }
            }
        }

        private static bool TryParseEnvDouble(string envName, out double value)
        {
            value = default;
            var raw = GetConfigHelper.GetEnv(envName, "");
            return double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out value);
        }

        private static string ResolveOSPlatform()
        {
            if (OperatingSystem.IsAndroid()) return "android";
            if (OperatingSystem.IsWindows()) return "windows";
            if (OperatingSystem.IsLinux()) return "linux";
            if (OperatingSystem.IsMacOS()) return "macos";
            return "linux";
        }

    }
}
