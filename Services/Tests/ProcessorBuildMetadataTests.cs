using System;
using System.Reflection;
using NetworkMonitor.Processor;
using Xunit;

namespace NetworkMonitorProcessor.Services.Tests;

public sealed class ProcessorBuildMetadataTests
{
    [Fact]
    public void Linux_processor_build_embeds_its_default_platform_type()
    {
        Assert.Equal("Linux",
            ProcessorBuildMetadata.ReadPType(typeof(Program).Assembly));
    }

    [Fact]
    public void Reads_processor_type_from_build_metadata()
    {
        var metadata = new AssemblyMetadataAttribute(
            "NetworkMonitor.Processor.PType", "Linux-arm64");
        Assert.Equal("Linux-arm64",
            ProcessorBuildMetadata.ResolvePType(new[] { metadata }));
    }

    [Fact]
    public void Missing_build_metadata_returns_blank_type()
    {
        Assert.Equal(string.Empty,
            ProcessorBuildMetadata.ResolvePType(Array.Empty<AssemblyMetadataAttribute>()));
    }
}
