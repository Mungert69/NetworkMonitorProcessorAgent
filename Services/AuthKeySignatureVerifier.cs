using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using NetworkMonitor.Connection;
using NetworkMonitor.Objects.ServiceMessage;

namespace NetworkMonitor.Processor.Services;

/// <summary>
/// Verifies ML-DSA signatures from trusted backend services.
/// The public key is deliberately compiled into every processor build: it is a
/// trust anchor, not a deployment secret, and does not depend on a writable
/// mobile asset directory or a Docker volume.
/// </summary>
public interface IAuthKeySignatureVerifier
{
    Task<bool> VerifyAsync(ProcessorInitObj processorInitObj, CancellationToken cancellationToken = default);
    Task<bool> VerifyBackendMessageAsync(string operation, IBackendSignedMessage message, CancellationToken cancellationToken = default);
}

public sealed class AuthKeySignatureVerifier : IAuthKeySignatureVerifier
{
    // ML-DSA-65 public key for the permanent backend signer shared by Data and Service.
    // This must be changed only if that signing key is intentionally replaced.
    private const string DataSigningPublicKeyPem = """
-----BEGIN PUBLIC KEY-----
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
j9/kYBQv
-----END PUBLIC KEY-----
""";

    private readonly ILogger _logger;
    private readonly NetConnectConfig _netConfig;
    private readonly IPlatformProcessRunner _runner;

    public AuthKeySignatureVerifier(ILogger logger, NetConnectConfig netConfig)
    {
        _logger = logger;
        _netConfig = netConfig;
#if ANDROID
        _runner = new AndroidProcWrapperRunner(logger);
#else
        _runner = new DefaultProcessRunner(logger);
#endif
    }

    public async Task<bool> VerifyAsync(ProcessorInitObj processorInitObj, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(processorInitObj.AuthKeySignature) || string.IsNullOrWhiteSpace(processorInitObj.AuthKey))
        {
            return false;
        }

        byte[] signature;
        try
        {
            signature = Convert.FromBase64String(processorInitObj.AuthKeySignature);
        }
        catch (FormatException)
        {
            return false;
        }

        var temporaryPrefix = Path.Combine(Path.GetTempPath(), $"networkmonitor-authkey-{Guid.NewGuid():N}");
        var publicKeyPath = temporaryPrefix + ".pub.pem";
        var payloadPath = temporaryPrefix + ".payload";
        var signaturePath = temporaryPrefix + ".sig";

        try
        {
            await File.WriteAllTextAsync(publicKeyPath, DataSigningPublicKeyPem, Encoding.ASCII, cancellationToken).ConfigureAwait(false);
            await File.WriteAllBytesAsync(payloadPath, AuthKeySignaturePayload.Create(_netConfig.AppID, processorInitObj.AuthKey), cancellationToken).ConfigureAwait(false);
            await File.WriteAllBytesAsync(signaturePath, signature, cancellationToken).ConfigureAwait(false);

            var (opensslPath, workingDirectory, providerPath) = GetOpenSslPaths();
            var arguments = string.Join(' ', new[]
            {
                "pkeyutl", "-verify", "-rawin", "-pubin", "-inkey", Quote(publicKeyPath),
                "-in", Quote(payloadPath), "-sigfile", Quote(signaturePath),
                "-provider", "default"
            });
            var environment = new Dictionary<string, string>
            {
                ["NM_CLOSE_STDIN"] = "true",
                ["OPENSSL_MODULES"] = providerPath
            };
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                environment["LD_LIBRARY_PATH"] = $"{providerPath}:{workingDirectory}";
            }

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(15));
            var output = await _runner.RunAsync(opensslPath, arguments, workingDirectory, environment, timeout.Token).ConfigureAwait(false);
            return output.Contains("Signature Verified Successfully", StringComparison.OrdinalIgnoreCase);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning(ex, "AuthKey signature verification could not be completed.");
            return false;
        }
        finally
        {
            DeleteTemporaryFile(publicKeyPath);
            DeleteTemporaryFile(payloadPath);
            DeleteTemporaryFile(signaturePath);
        }
    }

    public Task<bool> VerifyBackendMessageAsync(string operation, IBackendSignedMessage message, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(message.BackendSignature)) return Task.FromResult(false);
        return VerifyBackendPayloadAsync(operation, message, cancellationToken);
    }

    private async Task<bool> VerifyBackendPayloadAsync(string operation, IBackendSignedMessage message, CancellationToken cancellationToken)
    {
        byte[] signature;
        try { signature = Convert.FromBase64String(message.BackendSignature); }
        catch (FormatException) { return false; }

        var temporaryPrefix = Path.Combine(Path.GetTempPath(), $"networkmonitor-backend-{Guid.NewGuid():N}");
        var publicKeyPath = temporaryPrefix + ".pub.pem";
        var payloadPath = temporaryPrefix + ".payload";
        var signaturePath = temporaryPrefix + ".sig";
        try
        {
            await File.WriteAllTextAsync(publicKeyPath, DataSigningPublicKeyPem, Encoding.ASCII, cancellationToken).ConfigureAwait(false);
            await File.WriteAllBytesAsync(payloadPath, BackendMessageSignaturePayload.Create(operation, _netConfig.AppID, message), cancellationToken).ConfigureAwait(false);
            await File.WriteAllBytesAsync(signaturePath, signature, cancellationToken).ConfigureAwait(false);

            var (opensslPath, workingDirectory, providerPath) = GetOpenSslPaths();
            var arguments = string.Join(' ', new[]
            {
                "pkeyutl", "-verify", "-rawin", "-pubin", "-inkey", Quote(publicKeyPath),
                "-in", Quote(payloadPath), "-sigfile", Quote(signaturePath), "-provider", "default"
            });
            var environment = new Dictionary<string, string>
            {
                ["NM_CLOSE_STDIN"] = "true",
                ["OPENSSL_MODULES"] = providerPath
            };
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Windows)) environment["LD_LIBRARY_PATH"] = $"{providerPath}:{workingDirectory}";

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(15));
            var output = await _runner.RunAsync(opensslPath, arguments, workingDirectory, environment, timeout.Token).ConfigureAwait(false);
            return output.Contains("Signature Verified Successfully", StringComparison.OrdinalIgnoreCase);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning(ex, "Backend signature verification could not be completed for {Operation}.", operation);
            return false;
        }
        finally
        {
            DeleteTemporaryFile(publicKeyPath);
            DeleteTemporaryFile(payloadPath);
            DeleteTemporaryFile(signaturePath);
        }
    }

    private (string OpenSslPath, string WorkingDirectory, string ProviderPath) GetOpenSslPaths()
    {
        if (!string.IsNullOrWhiteSpace(_netConfig.NativeLibDir))
        {
            return (Path.Combine(_netConfig.NativeLibDir, "libopenssl_exec.so"), _netConfig.NativeLibDir, _netConfig.NativeLibDir);
        }

        var executableName = RuntimeInformation.IsOSPlatform(OSPlatform.Windows) ? "openssl.exe" : "openssl";
        return (Path.Combine(_netConfig.CommandPath, executableName), _netConfig.CommandPath, _netConfig.OqsProviderPath);
    }

    private static string Quote(string value) => $"\"{value.Replace("\\", "\\\\").Replace("\"", "\\\"")}\"";

    private static void DeleteTemporaryFile(string path)
    {
        try { File.Delete(path); }
        catch (IOException) { }
        catch (UnauthorizedAccessException) { }
    }
}
