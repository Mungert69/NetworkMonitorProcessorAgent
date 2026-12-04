using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using NetworkMonitor.Connection;
using NetworkMonitor.Objects.Repository.Helpers;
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
    private const string DataSigningPublicKeyPem = BackendSigningTrustAnchor.PublicKeyPem;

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

        // Prefer the exact received JSON. The payload is then built from the
        // sender's bytes, so a receiver built from an older schema still
        // verifies messages that contain fields it does not know about.
        if (message is IRawSignedMessage raw && !string.IsNullOrEmpty(raw.RawSignedDataJson))
        {
            var rawPayload = BackendMessageSignaturePayload.CreateFromRaw(
                operation,
                ProcessorRabbitTopology.GetRoutingId(_netConfig.AppID),
                raw.RawSignedDataJson,
                message.BackendSignature);
            if (rawPayload == null) return Task.FromResult(false);
            return VerifyPayloadAsync(operation, rawPayload, message.BackendSignature, cancellationToken);
        }

        var payload = BackendMessageSignaturePayload.Create(
            operation,
            ProcessorRabbitTopology.GetRoutingId(_netConfig.AppID),
            message);
        return VerifyPayloadAsync(operation, payload, message.BackendSignature, cancellationToken);
    }

    private async Task<bool> VerifyPayloadAsync(string operation, byte[] payload, string signatureBase64,
        CancellationToken cancellationToken)
    {
        byte[] signature;
        try { signature = Convert.FromBase64String(signatureBase64); }
        catch (FormatException) { return false; }

        var temporaryPrefix = Path.Combine(Path.GetTempPath(), $"networkmonitor-backend-{Guid.NewGuid():N}");
        var publicKeyPath = temporaryPrefix + ".pub.pem";
        var payloadPath = temporaryPrefix + ".payload";
        var signaturePath = temporaryPrefix + ".sig";
        try
        {
            await File.WriteAllTextAsync(publicKeyPath, DataSigningPublicKeyPem, Encoding.ASCII, cancellationToken).ConfigureAwait(false);
            await File.WriteAllBytesAsync(payloadPath, payload, cancellationToken).ConfigureAwait(false);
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
            var workingDirectory = !string.IsNullOrWhiteSpace(_netConfig.CommandPath)
                ? _netConfig.CommandPath
                : _netConfig.NativeLibDir;
            return (Path.Combine(_netConfig.NativeLibDir, "libopenssl_exec.so"), workingDirectory, _netConfig.NativeLibDir);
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
