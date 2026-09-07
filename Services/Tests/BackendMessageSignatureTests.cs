using System;
using System.Text.Json;
using NetworkMonitor.Objects.ServiceMessage;
using Xunit;

namespace NetworkMonitorProcessor.Services.Tests;

public class BackendMessageSignatureTests
{
    [Fact]
    public void Payload_BindsOperationProcessorAndMessage_ButNotSignature()
    {
        var message = new ProcessorScanDataObj { AgentID = "agent-1", Arguments = "first", BackendSignature = "old-signature" };
        var expected = BackendMessageSignaturePayload.Create("processorCommand", "agent-1", message);

        message.BackendSignature = "replacement-signature";
        Assert.Equal(expected, BackendMessageSignaturePayload.Create("processorCommand", "agent-1", message));
        Assert.NotEqual(expected, BackendMessageSignaturePayload.Create("processorScan", "agent-1", message));
        Assert.NotEqual(expected, BackendMessageSignaturePayload.Create("processorCommand", "agent-2", message));

        message.Arguments = "modified";
        Assert.NotEqual(expected, BackendMessageSignaturePayload.Create("processorCommand", "agent-1", message));
    }

    [Fact]
    public void Payload_IsStableAcrossRabbitJsonRoundTrip()
    {
        var published = new ProcessorScanDataObj
        {
            AgentID = "agent-1",
            MessageID = "message-1",
            Arguments = "--example",
            AuthKey = "legacy-auth-key"
        };
        var before = BackendMessageSignaturePayload.Create("processorCommand", "agent-1", published);
        var received = JsonSerializer.Deserialize<ProcessorScanDataObj>(JsonSerializer.Serialize(published));

        Assert.NotNull(received);
        Assert.Equal(before, BackendMessageSignaturePayload.Create("processorCommand", "agent-1", received!));
    }

}
