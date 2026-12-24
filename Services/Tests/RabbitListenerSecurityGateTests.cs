using System;
using System.Reflection;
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

namespace NetworkMonitorProcessor.Services.Tests;

public class RabbitListenerSecurityGateTests
{
    private static (RabbitListener listener, Mock<ICmdProcessorProvider> cmdProvider, Mock<IConnectProvider> connectProvider, Mock<ISensitiveOperationGate> gate)
        CreateListener(bool gateAllowed, Action<Mock<ISensitiveOperationGate>>? configureGate = null)
    {
        var logger = Mock.Of<ILogger>();
        var monitor = new Mock<IMonitorPingProcessor>().Object;
        var config = new NetConnectConfig(new ConfigurationBuilder().Build(), "TestSection");
        config.AuthKey = "test-auth";
        var states = new LocalProcessorStates();

        var cmdProvider = new Mock<ICmdProcessorProvider>();
        cmdProvider.Setup(p => p.PublishScanProcessorDataObj(It.IsAny<ProcessorScanDataObj>()))
            .ReturnsAsync(new ResultObj { Success = true });
        cmdProvider.Setup(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()))
            .Returns(Task.CompletedTask);
        var connectProvider = new Mock<IConnectProvider>();
        connectProvider.Setup(p => p.PublishScanProcessorDataObj(It.IsAny<ProcessorScanDataObj>()))
            .ReturnsAsync(new ResultObj { Success = true });
        connectProvider.Setup(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()))
            .Returns(Task.CompletedTask);

        var gate = new Mock<ISensitiveOperationGate>();
        gate.Setup(g => g.AuthorizeAsync(It.IsAny<SensitiveOperationRequest>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(gateAllowed
                ? ApprovalDecision.Allow("allowed by test")
                : ApprovalDecision.Deny("Denied by test gate"));
        configureGate?.Invoke(gate);

        var signatureVerifier = new Mock<IAuthKeySignatureVerifier>();
        signatureVerifier.Setup(v => v.VerifyBackendMessageAsync(
                It.IsAny<string>(), It.IsAny<IBackendSignedMessage>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        var listener = new RabbitListener(
            monitor,
            logger,
            config,
            states,
            cmdProvider.Object,
            connectProvider.Object,
            signatureVerifier.Object,
            gate.Object);

        return (listener, cmdProvider, connectProvider, gate);
    }

    private static ProcessorScanDataObj CreatePayload(string operation, string type, string arguments = "-sV 10.0.0.5") => new()
    {
        AuthKey = "test-auth",
        Type = type,
        Arguments = arguments,
        BackendSignature = Guid.NewGuid().ToString("N"),
        CallingService = "test-service",
        AgentID = "agent-1"
    };

    [Fact]
    public async Task ProcessorCommand_DeniedByGate_DoesNotExecuteButAcks()
    {
        var (listener, cmdProvider, _, gate) = CreateListener(gateAllowed: false);
        try
        {
            var payload = CreatePayload("processorCommand", "Nmap");

            var result = await listener.ProcessorCommand(payload);

            Assert.False(result.Success);
            Assert.Contains("Denied by test gate", result.Message);
            gate.Verify(g => g.AuthorizeAsync(
                It.Is<SensitiveOperationRequest>(r => r.Operation == "processorCommand" && r.Type == "Nmap"),
                It.IsAny<CancellationToken>()), Times.Once);
            cmdProvider.Verify(p => p.GetProcessor(It.IsAny<string>()), Times.Never);
            cmdProvider.Verify(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()), Times.Once);
            cmdProvider.Verify(p => p.PublishScanProcessorDataObj(It.IsAny<ProcessorScanDataObj>()), Times.Once);
            Assert.False(payload.ScanCommandSuccess);
        }
        finally
        {
            listener.Dispose();
        }
    }

    [Fact]
    public async Task ProcessorCommand_AllowedByGate_ProceedsToProcessor()
    {
        var (listener, cmdProvider, _, gate) = CreateListener(gateAllowed: true);
        try
        {
            var processor = new Mock<ICmdProcessor>();
            processor.Setup(p => p.QueueCommand(It.IsAny<CancellationTokenSource>(), It.IsAny<ProcessorScanDataObj>()))
                .ReturnsAsync(new ResultObj { Success = true, Message = "ram" });
            cmdProvider.Setup(p => p.GetProcessor("Nmap")).Returns(processor.Object);

            var payload = CreatePayload("processorCommand", "Nmap");

            var result = await listener.ProcessorCommand(payload);

            Assert.True(result.Success);
            gate.Verify(g => g.AuthorizeAsync(It.IsAny<SensitiveOperationRequest>(), It.IsAny<CancellationToken>()), Times.Once);
            cmdProvider.Verify(p => p.PublishAckMessage(payload), Times.Once);
            processor.Verify(p => p.QueueCommand(It.IsAny<CancellationTokenSource>(), payload), Times.Once);
        }
        finally
        {
            listener.Dispose();
        }
    }

    [Fact]
    public async Task ProcessorCommand_AcksBeforeWaitingForApprovalDecision()
    {
        var gateEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var gateRelease = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var (listener, cmdProvider, _, _) = CreateListener(gateAllowed: false, configureGate: gate =>
        {
            gate.Setup(g => g.AuthorizeAsync(It.IsAny<SensitiveOperationRequest>(), It.IsAny<CancellationToken>()))
                .Returns(async (SensitiveOperationRequest request, CancellationToken cancellationToken) =>
                {
                    gateEntered.TrySetResult(true);
                    await gateRelease.Task;
                    return ApprovalDecision.Deny("Denied after wait");
                });
        });
        try
        {
            var payload = CreatePayload("processorCommand", "Nmap");

            var commandTask = listener.ProcessorCommand(payload);
            await gateEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            cmdProvider.Verify(p => p.PublishAckMessage(payload), Times.Once);
            Assert.False(commandTask.IsCompleted);

            gateRelease.TrySetResult(true);
            var result = await commandTask;

            Assert.False(result.Success);
            Assert.Contains("Denied after wait", result.Message);
            cmdProvider.Verify(p => p.PublishScanProcessorDataObj(payload), Times.Once);
        }
        finally
        {
            listener.Dispose();
        }
    }

    [Fact]
    public async Task ProcessorScan_DeniedByGate_DoesNotStartScan()
    {
        var (listener, cmdProvider, _, _) = CreateListener(gateAllowed: false);
        try
        {
            var payload = CreatePayload("processorScan", string.Empty);
            payload.UseDefaultEndpoint = true;

            var result = await listener.ProcessorScan(payload);

            Assert.False(result.Success);
            Assert.Contains("Denied by test gate", result.Message);
            cmdProvider.Verify(p => p.GetProcessor(It.IsAny<string>()), Times.Never);
            cmdProvider.Verify(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()), Times.Once);
            cmdProvider.Verify(p => p.PublishScanProcessorDataObj(payload), Times.Once);
        }
        finally
        {
            listener.Dispose();
        }
    }

    [Fact]
    public async Task AddCmdProcessor_DeniedByGate_DoesNotCompileOrRegisterCode()
    {
        var (listener, cmdProvider, _, _) = CreateListener(gateAllowed: false);
        try
        {
            var payload = CreatePayload("addCmdProcessor", "MyProcessor", "namespace Example { }");
            var method = typeof(RabbitListener).GetMethod("AddCmdProcessor", BindingFlags.NonPublic | BindingFlags.Instance)!;

            var task = (Task<ResultObj>)method.Invoke(listener, new object?[] { payload })!;
            var result = await task;

            Assert.False(result.Success);
            cmdProvider.Verify(p => p.AddCmdProcessor(It.IsAny<ProcessorScanDataObj>()), Times.Never);
            cmdProvider.Verify(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()), Times.Once);
            cmdProvider.Verify(p => p.PublishScanProcessorDataObj(payload), Times.Once);
        }
        finally
        {
            listener.Dispose();
        }
    }

    [Fact]
    public async Task AddConnect_DeniedByGate_DoesNotCompileOrRegisterCode()
    {
        var (listener, _, connectProvider, _) = CreateListener(gateAllowed: false);
        try
        {
            var payload = CreatePayload("addConnect", "MyConnect", "namespace Example { }");
            var method = typeof(RabbitListener).GetMethod("AddConnect", BindingFlags.NonPublic | BindingFlags.Instance)!;

            var task = (Task<ResultObj>)method.Invoke(listener, new object?[] { payload })!;
            var result = await task;

            Assert.False(result.Success);
            connectProvider.Verify(p => p.AddConnect(It.IsAny<ProcessorScanDataObj>()), Times.Never);
            connectProvider.Verify(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()), Times.Once);
            connectProvider.Verify(p => p.PublishScanProcessorDataObj(payload), Times.Once);
        }
        finally
        {
            listener.Dispose();
        }
    }

    [Fact]
    public async Task DeleteCmdProcessor_DeniedByGate_DoesNotDelete()
    {
        var (listener, cmdProvider, _, gate) = CreateListener(gateAllowed: false);
        try
        {
            var payload = CreatePayload("deleteCmdProcessor", "MyProcessor", "");

            var result = await listener.DeleteCmdProcessor(payload);

            Assert.False(result.Success);
            Assert.Contains("Denied by test gate", result.Message);
            gate.Verify(g => g.AuthorizeAsync(
                It.Is<SensitiveOperationRequest>(r => r.Operation == "deleteCmdProcessor" && r.Type == "MyProcessor"),
                It.IsAny<CancellationToken>()), Times.Once);
            cmdProvider.Verify(p => p.DeleteCmdProcessor(It.IsAny<ProcessorScanDataObj>()), Times.Never);
            cmdProvider.Verify(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()), Times.Once);
            cmdProvider.Verify(p => p.PublishScanProcessorDataObj(payload), Times.Once);
        }
        finally
        {
            listener.Dispose();
        }
    }

    [Fact]
    public async Task GetCmdProcessorSource_DeniedByGate_DoesNotPublishSource()
    {
        var (listener, cmdProvider, _, gate) = CreateListener(gateAllowed: false);
        try
        {
            var payload = CreatePayload("getCmdProcessorSource", "MyProcessor", "");

            var result = await listener.GetCommandSource(payload);

            Assert.False(result.Success);
            Assert.Contains("Denied by test gate", result.Message);
            gate.Verify(g => g.AuthorizeAsync(
                It.Is<SensitiveOperationRequest>(r => r.Operation == "getCmdProcessorSource" && r.Type == "MyProcessor"),
                It.IsAny<CancellationToken>()), Times.Once);
            cmdProvider.Verify(p => p.PublishSourceCode(It.IsAny<ProcessorScanDataObj>()), Times.Never);
            cmdProvider.Verify(p => p.GetProcessor(It.IsAny<string>()), Times.Never);
            cmdProvider.Verify(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()), Times.Once);
            cmdProvider.Verify(p => p.PublishScanProcessorDataObj(payload), Times.Once);
        }
        finally
        {
            listener.Dispose();
        }
    }

    [Fact]
    public async Task DeleteConnect_DeniedByGate_DoesNotDelete()
    {
        var (listener, _, connectProvider, gate) = CreateListener(gateAllowed: false);
        try
        {
            var payload = CreatePayload("deleteConnect", "MyConnect", "");
            var method = typeof(RabbitListener).GetMethod("DeleteConnect", BindingFlags.NonPublic | BindingFlags.Instance)!;

            var task = (Task<ResultObj>)method.Invoke(listener, new object?[] { payload })!;
            var result = await task;

            Assert.False(result.Success);
            Assert.Contains("Denied by test gate", result.Message);
            gate.Verify(g => g.AuthorizeAsync(
                It.Is<SensitiveOperationRequest>(r => r.Operation == "deleteConnect" && r.Type == "MyConnect"),
                It.IsAny<CancellationToken>()), Times.Once);
            connectProvider.Verify(p => p.DeleteConnect(It.IsAny<ProcessorScanDataObj>()), Times.Never);
            connectProvider.Verify(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()), Times.Once);
            connectProvider.Verify(p => p.PublishScanProcessorDataObj(payload), Times.Once);
        }
        finally
        {
            listener.Dispose();
        }
    }

    [Fact]
    public async Task GetConnectSource_DeniedByGate_DoesNotPublishSource()
    {
        var (listener, _, connectProvider, gate) = CreateListener(gateAllowed: false);
        try
        {
            var payload = CreatePayload("getConnectSource", "MyConnect", "");

            var result = await listener.GetConnectSource(payload);

            Assert.False(result.Success);
            Assert.Contains("Denied by test gate", result.Message);
            gate.Verify(g => g.AuthorizeAsync(
                It.Is<SensitiveOperationRequest>(r => r.Operation == "getConnectSource" && r.Type == "MyConnect"),
                It.IsAny<CancellationToken>()), Times.Once);
            connectProvider.Verify(p => p.PublishSourceCode(It.IsAny<ProcessorScanDataObj>()), Times.Never);
            connectProvider.Verify(p => p.PublishAckMessage(It.IsAny<ProcessorScanDataObj>()), Times.Once);
            connectProvider.Verify(p => p.PublishScanProcessorDataObj(payload), Times.Once);
        }
        finally
        {
            listener.Dispose();
        }
    }
}
