using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using Moq;
using NetworkMonitor.Connection;
using NetworkMonitor.Objects.Repository;
using NetworkMonitor.Processor.Services;
using Xunit;
using System.Threading.Tasks;
using System.Collections.Generic;
using System.Linq;
using NetworkMonitor.Objects;
using NetworkMonitor.Objects.Repository.Helpers;

namespace NetworkMonitorProcessor.Services.Tests
{
    public class DummyConnectProvider : IConnectProvider
    {
        public List<string> ConnectTypes { get; } = new();

        public Task<ResultObj> AddConnect(NetworkMonitor.Objects.ServiceMessage.ProcessorScanDataObj processorScanDataObj) => Task.FromResult(new ResultObj());
        public INetConnect? CreateConnect(string connectType) => null;
        public Task<ResultObj> DeleteConnect(NetworkMonitor.Objects.ServiceMessage.ProcessorScanDataObj processorScanDataObj) => Task.FromResult(new ResultObj());
        public Task PublishAckMessage(NetworkMonitor.Objects.ServiceMessage.ProcessorScanDataObj processorScanDataObj) => Task.CompletedTask;
        public Task<ResultObj> PublishConnectList(NetworkMonitor.Objects.ServiceMessage.ProcessorScanDataObj processorScanDataObj) => Task.FromResult(new ResultObj());
        public Task<ResultObj> PublishScanProcessorDataObj(NetworkMonitor.Objects.ServiceMessage.ProcessorScanDataObj processorScanDataObj) => Task.FromResult(new ResultObj());
        public Task<ResultObj> PublishSourceCode(NetworkMonitor.Objects.ServiceMessage.ProcessorScanDataObj processorScanDataObj) => Task.FromResult(new ResultObj());
        public Task<ResultObj> Setup() => Task.FromResult(new ResultObj());
    }

    public class RabbitListenerSetupTest
    {
        private sealed class InspectableRabbitListener : RabbitListener
        {
            public InspectableRabbitListener(
                IMonitorPingProcessor monitorPingProcessor,
                ILogger logger,
                NetConnectConfig netConnectConfig,
                LocalProcessorStates localProcessorStates,
                ICmdProcessorProvider cmdProcessorProvider,
                IConnectProvider connectProvider)
                : base(monitorPingProcessor, logger, netConnectConfig, localProcessorStates, cmdProcessorProvider, connectProvider)
            {
            }

            public IReadOnlyList<RabbitMQObj> InitializeRabbitMQObjs()
            {
                base.InitRabbitMQObjs();
                return _rabbitMQObjs;
            }
        }

        [Fact]
        public async Task RabbitListener_Constructs_With_Current_Ctor_Path()
        {
            var logger = new Mock<ILogger>().Object;
            var monitor = new Mock<IMonitorPingProcessor>().Object;
            var cmdProvider = new Mock<ICmdProcessorProvider>().Object;
            var states = new LocalProcessorStates();

            // Build minimal NetConnectConfig
            var cfg = new NetConnectConfig(new Microsoft.Extensions.Configuration.ConfigurationBuilder().Build(), "TestSection");
            typeof(NetConnectConfig).GetField("_localSystemUrl", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
                ?.SetValue(cfg, new SystemUrl { RabbitHostName = "localhost", RabbitPort = 5672, UseTls = false, RabbitInstanceName = "test" });

            var listener = new RabbitListener(monitor, logger, cfg, states, cmdProvider, connectProvider: new DummyConnectProvider());

            // We don't call Setup() to avoid needing a live RabbitMQ.
            // Construction should succeed under current wiring.
            Assert.NotNull(listener);
        }

        [Theory]
        [InlineData("usersetup")]
        [InlineData("6f758d64-0284-4f90-b23a-2016772fcdaf-usersetup")]
        public void RabbitListener_DoesNotCreateConsumers_ForBootstrapAppId(string appId)
        {
            var listener = CreateInspectableListener(appId);

            try
            {
                Assert.Empty(listener.InitializeRabbitMQObjs());
            }
            finally
            {
                listener.Dispose();
            }
        }

        [Theory]
        [InlineData("configured-processor-id")]
        [InlineData("usersetup-workstation")]
        public void RabbitListener_CreatesConsumers_ForNonBootstrapAppId(string appId)
        {
            var listener = CreateInspectableListener(appId);

            try
            {
                var rabbitMQObjs = listener.InitializeRabbitMQObjs();

                string routingId = ProcessorRabbitTopology.GetRoutingId(appId);
                Assert.Equal(22, rabbitMQObjs.Count);
                Assert.All(rabbitMQObjs, obj => Assert.Equal(ProcessorRabbitTopology.CommandsExchange, obj.ExchangeName));
                Assert.Contains(rabbitMQObjs, obj => obj.QueueName == ProcessorRabbitTopology.BuildQueueName(routingId, "processorAuthKey"));
                Assert.Contains(rabbitMQObjs, obj => obj.QueueName == ProcessorRabbitTopology.BuildQueueName(routingId, "processorCommand"));
            }
            finally
            {
                listener.Dispose();
            }
        }

        [Fact]
        public void RabbitListener_CreatesV2QueuesOnSharedTopicExchange_WhenEnabled()
        {
            const string appId = "processor@example.com-workstation";
            string routingId = ProcessorRabbitTopology.GetRoutingId(appId);
            var listener = CreateInspectableListener(
                appId,
                ProcessorRabbitTopology.Version);

            try
            {
                var rabbitMQObjs = listener.InitializeRabbitMQObjs();

                Assert.Equal(22, rabbitMQObjs.Count);
                Assert.All(rabbitMQObjs, obj =>
                {
                    Assert.Equal(ProcessorRabbitTopology.CommandsExchange, obj.ExchangeName);
                    Assert.Equal(RabbitMQ.Client.ExchangeType.Topic, obj.Type);
                    Assert.StartsWith(
                        "monitorProcessor.queue." + routingId + ".",
                        obj.QueueName);
                    Assert.True(obj.UseExplicitQueueName);
                    Assert.False(obj.IsOptional);
                    Assert.False(obj.DeclareExchange);
                    Assert.Single(obj.RoutingKeys);
                    Assert.StartsWith(routingId + ".", obj.RoutingKeys[0]);
                });
                Assert.Contains(rabbitMQObjs, obj =>
                    obj.QueueName == "monitorProcessor.queue." + routingId + ".processorCommand" &&
                    obj.RoutingKeys[0] == routingId + ".processorCommand");
            }
            finally
            {
                listener.Dispose();
            }
        }

        [Fact]
        public async Task SetAuthKey_RejectsAnUpdateWhoseSignatureDoesNotVerify()
        {
            var settings = new Dictionary<string, string?> { ["AppID"] = "configured-processor-id" };
            var cfg = new Microsoft.Extensions.Configuration.ConfigurationBuilder()
                .AddInMemoryCollection(settings)
                .Build();
            var netConfig = new NetConnectConfig(cfg, "TestSection");
            var monitor = new Mock<IMonitorPingProcessor>();
            var verifier = new Mock<IAuthKeySignatureVerifier>();
            verifier.Setup(x => x.VerifyAsync(It.IsAny<NetworkMonitor.Objects.ServiceMessage.ProcessorInitObj>(), default))
                .ReturnsAsync(false);

            var listener = new RabbitListener(
                monitor.Object,
                new Mock<ILogger>().Object,
                netConfig,
                new LocalProcessorStates(),
                new Mock<ICmdProcessorProvider>().Object,
                new DummyConnectProvider(),
                verifier.Object);

            try
            {
                var result = await listener.SetAuthKey(new NetworkMonitor.Objects.ServiceMessage.ProcessorInitObj
                {
                    AuthKey = "replacement-auth-key",
                    AuthKeySignature = "invalid"
                });

                Assert.False(result.Success);
                monitor.Verify(x => x.SetAuthKey(It.IsAny<NetworkMonitor.Objects.ServiceMessage.ProcessorInitObj>()), Times.Never);
            }
            finally
            {
                listener.Dispose();
            }
        }

        [Fact]
        public async Task SetAuthKey_RejectsAReplayedMessage()
        {
            var settings = new Dictionary<string, string?> { ["AppID"] = "configured-processor-id" };
            var cfg = new Microsoft.Extensions.Configuration.ConfigurationBuilder()
                .AddInMemoryCollection(settings)
                .Build();
            var netConfig = new NetConnectConfig(cfg, "TestSection");
            var monitor = new Mock<IMonitorPingProcessor>();
            monitor.Setup(x => x.SetAuthKey(It.IsAny<NetworkMonitor.Objects.ServiceMessage.ProcessorInitObj>()))
                .ReturnsAsync(new ResultObj { Success = true, Message = "auth key set" });
            var verifier = new Mock<IAuthKeySignatureVerifier>();
            verifier.Setup(x => x.VerifyAsync(It.IsAny<NetworkMonitor.Objects.ServiceMessage.ProcessorInitObj>(), default))
                .ReturnsAsync(true);

            var listener = new RabbitListener(
                monitor.Object,
                new Mock<ILogger>().Object,
                netConfig,
                new LocalProcessorStates(),
                new Mock<ICmdProcessorProvider>().Object,
                new DummyConnectProvider(),
                verifier.Object);

            try
            {
                var message = new NetworkMonitor.Objects.ServiceMessage.ProcessorInitObj
                {
                    AuthKey = "replacement-auth-key",
                    AuthKeySignature = "valid-authkey-signature"
                };

                var first = await listener.SetAuthKey(message);
                var second = await listener.SetAuthKey(message);

                Assert.True(first.Success);
                Assert.False(second.Success);
                Assert.Contains("Replayed", second.Message);
                monitor.Verify(
                    x => x.SetAuthKey(It.IsAny<NetworkMonitor.Objects.ServiceMessage.ProcessorInitObj>()),
                    Times.Once);
            }
            finally
            {
                listener.Dispose();
            }
        }

        [Fact]
        public async Task ValidateBackendSignature_RejectsAReplayedMessage()
        {
            var settings = new Dictionary<string, string?> { ["AppID"] = "configured-processor-id" };
            var cfg = new Microsoft.Extensions.Configuration.ConfigurationBuilder()
                .AddInMemoryCollection(settings)
                .Build();
            var netConfig = new NetConnectConfig(cfg, "TestSection");
            var verifier = new Mock<IAuthKeySignatureVerifier>();
            verifier.Setup(x => x.VerifyBackendMessageAsync(
                    It.IsAny<string>(), It.IsAny<NetworkMonitor.Objects.ServiceMessage.IBackendSignedMessage>(), default))
                .ReturnsAsync(true);

            var listener = new RabbitListener(
                new Mock<IMonitorPingProcessor>().Object,
                new Mock<ILogger>().Object,
                netConfig,
                new LocalProcessorStates(),
                new Mock<ICmdProcessorProvider>().Object,
                new DummyConnectProvider(),
                verifier.Object);

            try
            {
                var message = new NetworkMonitor.Objects.ServiceMessage.ProcessorScanDataObj
                {
                    AgentID = "agent-1",
                    BackendSignature = "valid-backend-signature"
                };

                Assert.True(await listener.ValidateBackendSignatureAsync("processorCommand", message, new ResultObj()));

                var replay = new ResultObj();
                Assert.False(await listener.ValidateBackendSignatureAsync("processorCommand", message, replay));
                Assert.Contains("Replayed", replay.Message);
            }
            finally
            {
                listener.Dispose();
            }
        }

        private static InspectableRabbitListener CreateInspectableListener(
            string appId,
            int topologyVersion = ProcessorRabbitTopology.Version)
        {
            var settings = new Dictionary<string, string?>
            {
                ["AppID"] = appId,
                ["RabbitTopologyVersion"] = topologyVersion.ToString(),
                ["LocalSystemUrl:RabbitHostName"] = "localhost",
                ["LocalSystemUrl:RabbitPort"] = "5672",
                ["LocalSystemUrl:RabbitInstanceName"] = appId,
                ["LocalSystemUrl:UseTls"] = "false"
            };
            var configuration = new Microsoft.Extensions.Configuration.ConfigurationBuilder()
                .AddInMemoryCollection(settings)
                .Build();
            var cfg = new NetConnectConfig(configuration, "TestSection");

            return new InspectableRabbitListener(
                new Mock<IMonitorPingProcessor>().Object,
                new Mock<ILogger>().Object,
                cfg,
                new LocalProcessorStates(),
                new Mock<ICmdProcessorProvider>().Object,
                new DummyConnectProvider());
        }
    }
}
