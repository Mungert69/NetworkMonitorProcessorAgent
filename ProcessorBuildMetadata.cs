using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;

namespace NetworkMonitor.Processor;

internal static class ProcessorBuildMetadata
{
    private const string ProcessorPTypeKey = "NetworkMonitor.Processor.PType";

    public static string ReadPType(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);

        return ResolvePType(assembly.GetCustomAttributes<AssemblyMetadataAttribute>());
    }

    internal static string ResolvePType(IEnumerable<AssemblyMetadataAttribute> attributes)
    {
        ArgumentNullException.ThrowIfNull(attributes);

        var metadata = attributes
            .FirstOrDefault(attribute =>
                string.Equals(attribute.Key, ProcessorPTypeKey, StringComparison.Ordinal));

        return metadata?.Value?.Trim() ?? string.Empty;
    }
}
