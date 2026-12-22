using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Moq;
using NetworkMonitor.Objects;
using NetworkMonitor.Objects.Repository;
using NetworkMonitor.Connection;
using NetworkMonitor.DTOs;
using NetworkMonitor.Processor.Services;
using NetworkMonitor.Objects.ServiceMessage; // <-- Add this for ProcessorInitObj
using NetworkMonitor.Security;
using Xunit;

public class MonitorPingProcessorTest
{
    // DummyConnectFactory and DummyNetConnect for test injection
    private class DummyConnectFactory : IConnectFactory
    {
        public INetConnect GetNetConnectObj(MonitorPingInfo monitorPingInfo, PingParams pingParams) =>
            new DummyNetConnect(monitorPingInfo);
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
    private class DummyNetConnect : INetConnect
    {
        public DummyNetConnect(MonitorPingInfo mpi)
        {
            MpiStatic = new MPIStatic { MonitorIPID = mpi.MonitorIPID, EndPointType = mpi.EndPointType, Enabled = mpi.Enabled };
            IsEnabled = mpi.Enabled;
            Cts = new CancellationTokenSource();
            MpiConnect = new MPIConnect(); // Fix CS8618: ensure non-null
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

    private MonitorPingProcessor CreateProcessor(
        out Mock<ILogger> loggerMock,
        out Mock<IFileRepo> fileRepoMock,
        out Mock<IRabbitRepo> rabbitRepoMock,
        out Mock<IProtectedConfigManager> protectedConfigManagerMock,
        out NetConnectConfig config,
        IConnectCycleLifecycle? cycleLifecycle = null)
    {
        loggerMock = new Mock<ILogger>();
        fileRepoMock = new Mock<IFileRepo>();
        rabbitRepoMock = new Mock<IRabbitRepo>();
        protectedConfigManagerMock = new Mock<IProtectedConfigManager>();
        protectedConfigManagerMock
            .Setup(m => m.PersistAndSaveAsync(
                It.IsAny<NetConnectConfig>(),
                It.IsAny<IEnumerable<ProtectedParameter>>(),
                It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        config = new NetConnectConfig(new Microsoft.Extensions.Configuration.ConfigurationBuilder().Build(), "TestSection");
        typeof(NetConnectConfig).GetField("_appID", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
            ?.SetValue(config, "test-app");
        typeof(NetConnectConfig).GetField("_localSystemUrl", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
            ?.SetValue(config, new SystemUrl { RabbitInstanceName = "test", RabbitHostName = "localhost", RabbitPort = 5672 });
        var processorStates = new LocalProcessorStates();
        var connectFactory = new DummyConnectFactory();
        return new MonitorPingProcessor(
            loggerMock.Object,
            config,
            connectFactory,
            fileRepoMock.Object,
            rabbitRepoMock.Object,
            processorStates,
            protectedConfigManagerMock.Object,
            cycleLifecycle: cycleLifecycle
        );
    }

    [Theory]
    [InlineData("", false)]
    [InlineData("none", false)]
    [InlineData("test-auth-key", true)]
    public async Task StartupHostConfigRequestRequiresRegisteredProcessor(string authKey, bool expected)
    {
        using var processor = CreateProcessor(out _, out _, out var rabbitRepo, out _, out var config);
        config.AuthKey = authKey;

        await processor.RequestStartupHostConfigAsync();

        rabbitRepo.Verify(repo => repo.PublishAsync("processorReady",
                It.Is<ProcessorInitObj>(ready => ready.IsProcessorReady && ready.RequestHostConfig &&
                    ready.OldestDateStartedUtc == null), ""),
            expected ? Times.Once() : Times.Never());
    }

    [Fact]
    public async Task StartupHostConfigRequestSkipsGeneratedBootstrapAppId()
    {
        using var processor = CreateProcessor(out _, out _, out var rabbitRepo, out _, out var config);
        typeof(NetConnectConfig).GetField("_appID", BindingFlags.NonPublic | BindingFlags.Instance)!
            .SetValue(config, "6f758d64-0284-4f90-b23a-2016772fcdaf-usersetup");
        config.AuthKey = "test-auth-key";

        await processor.RequestStartupHostConfigAsync();

        rabbitRepo.Verify(repo => repo.PublishAsync("processorReady",
            It.IsAny<ProcessorInitObj>(), It.IsAny<string>()), Times.Never());
    }

    [Fact]
    public async Task StartupHostConfigRequestReportsOldestHostWithMeasurements()
    {
        using var processor = CreateProcessor(out _, out _, out var rabbitRepo, out _, out var config);
        config.AuthKey = "test-auth-key";
        var flags = System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance;
        var monitors = (MonitorPingCollection)typeof(MonitorPingProcessor).GetField("_monitorPingCollection", flags)!.GetValue(processor)!;
        var oldest = new DateTimeOffset(2026, 11, 29, 6, 0, 0, TimeSpan.Zero);
        monitors.MonitorPingInfos.TryAdd(1, new MonitorPingInfo { DateStarted = oldest.UtcDateTime, PacketsSent = 1 });
        monitors.MonitorPingInfos.TryAdd(2, new MonitorPingInfo { DateStarted = oldest.UtcDateTime.AddMinutes(1), PacketsSent = 3 });
        monitors.MonitorPingInfos.TryAdd(3, new MonitorPingInfo { DateStarted = oldest.UtcDateTime.AddMinutes(-1) });

        await processor.RequestStartupHostConfigAsync();

        rabbitRepo.Verify(repo => repo.PublishAsync("processorReady",
            It.Is<ProcessorInitObj>(ready => ready.RequestHostConfig && ready.OldestDateStartedUtc == oldest), ""), Times.Once);
    }

    [Theory]
    [InlineData(false, false, true)]
    [InlineData(true, false, false)]
    [InlineData(true, true, true)]
    public async Task EmptyFullRefreshClearsHostsUnlessANewerUpdateKeepsThem(
        bool replaceAllHosts, bool laterUpdate, bool expectHost)
    {
        using var processor = CreateProcessor(out _, out var fileRepo, out _, out _, out _);
        var flags = System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance;
        var state = (LocalProcessorStates)typeof(MonitorPingProcessor).GetField("_processorStates", flags)!.GetValue(processor)!;
        state.IsSetup = true;
        var savedHosts = new List<MonitorIP>();
        fileRepo.Setup(repo => repo.GetStateJsonZAsync<List<MonitorIP>>("MonitorIPs"))
            .ReturnsAsync(() => savedHosts.ToList());
        fileRepo.Setup(repo => repo.SaveStateJsonZAsync("MonitorIPs", It.IsAny<List<MonitorIP>>()))
            .Callback<string, List<MonitorIP>>((_, hosts) => savedHosts = hosts.ToList())
            .ReturnsAsync(Array.Empty<byte>());

        processor.AddMonitorIPsToQueueDic(new ProcessorQueueDicObj
        {
            MonitorIPs = new List<UpdateMonitorIP> { new() { ID = 1, EndPointType = "icmp", Enabled = false } }
        });
        var cycle = new ProcessorConnectObj();
        await processor.Connect(cycle);
        Assert.Single(savedHosts);

        processor.AddMonitorIPsToQueueDic(new ProcessorQueueDicObj
        {
            ReplaceAllHosts = replaceAllHosts,
            UserId = "startup"
        });
        if (laterUpdate)
        {
            processor.AddMonitorIPsToQueueDic(new ProcessorQueueDicObj
            {
                MonitorIPs = new List<UpdateMonitorIP> { new() { ID = 1, EndPointType = "icmp", Enabled = false } }
            });
        }
        Assert.Single(savedHosts);
        await processor.Connect(cycle);
        Assert.Equal(expectHost, savedHosts.Any());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InjectedCycleLifecycleHandlesEmptyAndStandardEndpointCycles(bool hasHost)
    {
        var lifecycle = new Mock<IConnectCycleLifecycle>();
        lifecycle.Setup(c => c.TryPrepareConnect(It.IsAny<INetConnect>())).Returns(true);
        var processor = CreateProcessor(out _, out _, out _, out _, out _, lifecycle.Object);
        var flags = System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance;
        var state = (LocalProcessorStates)typeof(MonitorPingProcessor).GetField("_processorStates", flags)!.GetValue(processor)!;
        state.IsSetup = true;
        if (hasHost)
        {
            var info = new MonitorPingInfo { MonitorIPID = 1, EndPointType = "icmp", Enabled = true };
            var monitors = (MonitorPingCollection)typeof(MonitorPingProcessor).GetField("_monitorPingCollection", flags)!.GetValue(processor)!;
            monitors.MonitorPingInfos.TryAdd(1, info);
            var connects = (NetConnectCollection)typeof(MonitorPingProcessor).GetField("_netConnectCollection", flags)!.GetValue(processor)!;
            connects.Add(info);
        }
        await processor.Connect(new ProcessorConnectObj { NextRunInterval = 25, MaxBuffer = 0 });
        lifecycle.Verify(c => c.BeginCycle(It.Is<IEnumerable<INetConnect>>(items => items.Count() == (hasHost ? 1 : 0))), Times.Once);
        lifecycle.Verify(c => c.CompleteCycle(), Times.Once);
        lifecycle.Verify(c => c.TryPrepareConnect(It.IsAny<INetConnect>()), hasHost ? Times.Once() : Times.Never());
        lifecycle.Verify(c => c.Stop(), Times.Never());
        processor.Dispose();
        lifecycle.Verify(c => c.Stop(), Times.Once());
    }

    [Fact]
    public async Task OnStoppingAsync_SetsProcessorStatesAndCallsRepos()
    {
        var processor = CreateProcessor(out var loggerMock, out var fileRepoMock, out var rabbitRepoMock, out var protectedConfigManagerMock, out var config);

        fileRepoMock.Setup(f => f.ShutdownAsync()).Returns(Task.CompletedTask);
        rabbitRepoMock.Setup(r => r.Shutdown());

        // Should not throw
        await processor.OnStoppingAsync();

        // Check processor states
        Assert.False(config.AgentUserFlow.IsAuthorized); // Not set in OnStoppingAsync, but you can check processorStates
        loggerMock.Verify(
            l => l.Log(
                LogLevel.Warning,
                It.IsAny<EventId>(),
                It.Is<It.IsAnyType>((v, t) => true), // Optionally check message here
                It.IsAny<Exception?>(),
                It.IsAny<Func<It.IsAnyType, Exception?, string>>()),
            Times.AtLeastOnce());
        fileRepoMock.Verify(f => f.ShutdownAsync(), Times.Once());
        rabbitRepoMock.Verify(r => r.Shutdown(), Times.Once());
    }

    [Fact]
    public async Task SetAuthKey_SetsAuthKeyAndCallsInit()
    {
        var processor = CreateProcessor(out var loggerMock, out var fileRepoMock, out var rabbitRepoMock, out var protectedConfigManagerMock, out var config);
        var initObj = new ProcessorInitObj { AuthKey = "mykey" };

        fileRepoMock.Setup(f => f.CheckFileExists(It.IsAny<string>(), It.IsAny<ILogger>()));
        protectedConfigManagerMock.Setup(m => m.PersistAndSaveAsync(
                config,
                It.IsAny<IEnumerable<ProtectedParameter>>(),
                It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask)
            .Verifiable();

        var result = await processor.SetAuthKey(initObj);

        Assert.True(config.AgentUserFlow.IsAuthorized);
        Assert.Equal("mykey", config.AuthKey);
        Assert.Contains("Success", result.Message);
        protectedConfigManagerMock.Verify();
    }

    [Fact]
    public async Task ProcessorUserEvent_UpdatesAgentUserFlow()
    {
        var processor = CreateProcessor(out var loggerMock, out var fileRepoMock, out var rabbitRepoMock, out var protectedConfigManagerMock, out var config);
        var userEvent = new ProcessorUserEventObj { IsLoggedInWebsite = true, IsHostsAdded = true };

        fileRepoMock.Setup(f => f.CheckFileExists(It.IsAny<string>(), It.IsAny<ILogger>()));
        protectedConfigManagerMock.Setup(m => m.PersistAndSaveAsync(config, ProtectedConfigurationParameters.All, It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask)
            .Verifiable();

        var result = await processor.ProcessorUserEvent(userEvent);

        Assert.True(config.AgentUserFlow.IsLoggedInWebsite);
        Assert.True(config.AgentUserFlow.IsHostsAdded);
        Assert.Contains("Success", result.Message);
        protectedConfigManagerMock.Verify();
    }

    [Fact]
    public async Task WakeUp_ReturnsSuccessIfSetupAndNotRunning()
    {
        var processor = CreateProcessor(out var loggerMock, out var fileRepoMock, out var rabbitRepoMock, out var protectedConfigManagerMock, out var config);
        // Simulate setup complete and not running
        var statesField = typeof(MonitorPingProcessor)
            .GetField("_processorStates", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        Assert.NotNull(statesField);
        var states = statesField.GetValue(processor) as LocalProcessorStates;
        Assert.NotNull(states);
        states.IsSetup = true;
        states.IsConnectRunning = false;

        var result = await processor.WakeUp();
        Assert.True(result.Success);
        Assert.Contains("Received WakeUp so Published event processorReady = true", result.Message);
    }

    [Fact]
    public async Task WakeUp_ReturnsWarningIfNotSetupOrRunning()
    {
        var processor = CreateProcessor(out var loggerMock, out var fileRepoMock, out var rabbitRepoMock, out var protectedConfigManagerMock, out var config);
        var statesField = typeof(MonitorPingProcessor)
            .GetField("_processorStates", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        Assert.NotNull(statesField);
        var states = statesField.GetValue(processor) as LocalProcessorStates;
        Assert.NotNull(states);
        states.IsSetup = false;
        states.IsConnectRunning = false;

        var result = await processor.WakeUp();
        Assert.False(result.Success);
        Assert.Contains("Warning", result.Message);

        states.IsSetup = true;
        states.IsConnectRunning = true;
        result = await processor.WakeUp();
        Assert.False(result.Success);
        Assert.Contains("Warning", result.Message);
    }

    [Fact]
    public async Task ResetAlerts_ForSiteHash_ResetsSiteHashInBothMonitorPingInfoAndNetConnect()
    {
        // Arrange
        var processor = CreateProcessor(out var loggerMock, out var fileRepoMock, out var rabbitRepoMock, out var envStoreMock, out var config);

        // Create a MonitorPingInfo and add it to the processor using only public APIs
        var monitorPingInfo = new MonitorPingInfo
        {
            MonitorIPID = 123,
            EndPointType = "sitehash",
            Enabled = true,
            SiteHash = "originalhash",
            AppID = processor.AppID // Ensure AppID matches processor for strict lookup
        };

        // Get the collections from the processor
        var monitorPingCollectionField = processor.GetType()
            .GetField("_monitorPingCollection", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        Assert.NotNull(monitorPingCollectionField);
        var monitorPingCollection = monitorPingCollectionField.GetValue(processor) as MonitorPingCollection;
        Assert.NotNull(monitorPingCollection);

        var netConnectCollectionField = processor.GetType()
            .GetField("_netConnectCollection", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        Assert.NotNull(netConnectCollectionField);
        var netConnectCollection = netConnectCollectionField.GetValue(processor) as NetConnectCollection;
        Assert.NotNull(netConnectCollection);

        // Add to both collections
        monitorPingCollection.MonitorPingInfos.TryAdd(monitorPingInfo.MonitorIPID, monitorPingInfo);
        netConnectCollection.Add(monitorPingInfo);

        // Set the SiteHash on both the MonitorPingInfo and the NetConnect in the collection
        Assert.True(monitorPingCollection.MonitorPingInfos.ContainsKey(123));
        monitorPingCollection.MonitorPingInfos[123].SiteHash = "originalhash";
        var netConnect = netConnectCollection.GetFilteredNetConnects().FirstOrDefault(nc => nc.MpiStatic.MonitorIPID == 123);
        Assert.NotNull(netConnect);
        netConnect.MpiStatic.SiteHash = "originalhash";

        // Act
        var results = await processor.ResetAlerts(new List<int> { 123 });

        // Assert
        Assert.Null(monitorPingCollection.MonitorPingInfos[123].SiteHash);
        Assert.Null(netConnect.MpiStatic.SiteHash);
        Assert.Contains(results, r => r.Success && r.Message.Contains("updated MonitorPingInfo with MonitorIPID 123"));
    }

    [Fact]
    public async Task ReconcileAlertStates_ResetsInactiveBackendFlagsAndPublishesOnce()
    {
        var processor = CreateProcessor(out _, out _, out var rabbitRepoMock, out _, out _);
        var monitors = (MonitorPingCollection)typeof(MonitorPingProcessor)
            .GetField("_monitorPingCollection", BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(processor)!;
        var info = new MonitorPingInfo
        {
            MonitorIPID = 123,
            AppID = processor.AppID,
            MonitorStatus = new StatusObj { AlertFlag = true, AlertSent = true, DownCount = 5 },
            MeasurementBreach = new MeasurementBreach("low", 1, 2, "ms", DateTime.UtcNow),
            IsDirtyDownCount = false
        };
        monitors.MonitorPingInfos.TryAdd(123, info);
        rabbitRepoMock.Setup(r => r.PublishAsync<AlertServiceAlertObj>(
                "alertMessageResetAlerts", It.IsAny<AlertServiceAlertObj>(), It.IsAny<string>()))
            .Returns(Task.CompletedTask);

        var states = new List<MonitorAlertStateObj> { new() { MonitorIPID = 123, AlertFlag = false } };
        var result = await processor.ReconcileAlertStates(states);

        Assert.True(result.Success);
        Assert.False(info.MonitorStatus.AlertFlag);
        Assert.False(info.MonitorStatus.AlertSent);
        Assert.Equal(0, info.MonitorStatus.DownCount);
        Assert.Null(info.MeasurementBreach);
        Assert.True(info.IsDirtyDownCount);
        rabbitRepoMock.Verify(r => r.PublishAsync<AlertServiceAlertObj>(
            "alertMessageResetAlerts",
            It.Is<AlertServiceAlertObj>(obj =>
                obj.AppID == processor.AppID &&
                obj.AlertFlagObjs.Count == 1 &&
                obj.AlertFlagObjs[0].ID == 123),
            It.IsAny<string>()), Times.Once);

        await processor.ReconcileAlertStates(states);
        rabbitRepoMock.Verify(r => r.PublishAsync<AlertServiceAlertObj>(
            "alertMessageResetAlerts", It.IsAny<AlertServiceAlertObj>(), It.IsAny<string>()),
            Times.Once);
    }

    [Fact]
    public async Task ReconcileAlertStates_RestoresActiveFlagWithoutTouchingAlertSent()
    {
        var processor = CreateProcessor(out _, out _, out var rabbitRepoMock, out _, out _);
        var monitors = (MonitorPingCollection)typeof(MonitorPingProcessor)
            .GetField("_monitorPingCollection", BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(processor)!;
        var info = new MonitorPingInfo
        {
            MonitorIPID = 123,
            AppID = processor.AppID,
            MonitorStatus = new StatusObj { AlertFlag = false, AlertSent = false }
        };
        monitors.MonitorPingInfos.TryAdd(123, info);

        var result = await processor.ReconcileAlertStates(
            new List<MonitorAlertStateObj> { new() { MonitorIPID = 123, AlertFlag = true } });

        Assert.True(result.Success);
        Assert.True(info.MonitorStatus.AlertFlag);
        Assert.False(info.MonitorStatus.AlertSent);
        rabbitRepoMock.Verify(r => r.PublishAsync<AlertServiceAlertObj>(
            "alertMessageResetAlerts", It.IsAny<AlertServiceAlertObj>(), It.IsAny<string>()), Times.Never);
    }

    [Fact]
    public async Task ReconcileAlertStates_DoesNotUseAlertSentOrUnknownIdsToReset()
    {
        var processor = CreateProcessor(out _, out _, out var rabbitRepoMock, out _, out _);
        var monitors = (MonitorPingCollection)typeof(MonitorPingProcessor)
            .GetField("_monitorPingCollection", BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(processor)!;
        var info = new MonitorPingInfo
        {
            MonitorIPID = 123,
            AppID = processor.AppID,
            MonitorStatus = new StatusObj { AlertFlag = false, AlertSent = true, DownCount = 3 }
        };
        monitors.MonitorPingInfos.TryAdd(123, info);

        var result = await processor.ReconcileAlertStates(new List<MonitorAlertStateObj>
        {
            new() { MonitorIPID = 123, AlertFlag = false },
            new() { MonitorIPID = 999, AlertFlag = false }
        });

        Assert.True(result.Success);
        Assert.False(info.MonitorStatus.AlertFlag);
        Assert.True(info.MonitorStatus.AlertSent);
        Assert.Equal(3, info.MonitorStatus.DownCount);
        rabbitRepoMock.Verify(r => r.PublishAsync<AlertServiceAlertObj>(
            "alertMessageResetAlerts", It.IsAny<AlertServiceAlertObj>(), It.IsAny<string>()), Times.Never);
    }

}
