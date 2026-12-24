# NetworkMonitorProcessorAgent

Agent runtime that executes monitor connects and command processors on demand.
It runs on edge devices or hosts, connects to RabbitMQ, and performs periodic
checks via `MonitorPingProcessor` while handling ad-hoc commands through
`CmdProcessorProvider`.

## Entry points
- `Program.cs` wires configuration, RabbitMQ, and long-running services.
- `Services/MonitorPingProcessor.cs` coordinates periodic checks and persistence.
- `Services/RabbitListener.cs` binds RabbitMQ exchanges for commands and control.

## Key flows
- Loads `NetConnectConfig` and state from `./state/`.
- Registers command processors (static + dynamic) via `CmdProcessorProvider`.
- Registers dynamic connect types via `ConnectProvider`.
- Builds `INetConnect` instances through `ConnectFactory`.
- Runs continuous monitoring and responds to `processorCommand` messages.

## Message security

Agent command/control routes use the shared ML-DSA policy and verify with the backend
public key. `processorAuthKey` has its dedicated AuthKey ML-DSA verifier. Agent-facing
operations are not protected with the shared backend HMAC key, because possession of a
shared HMAC key would allow an agent to forge backend messages. See the shared
[RabbitMQ security policy](../NetworkMonitorLib/Objects/Repository/README.md) before
adding or changing an operation.

## Sensitive operation approvals and High sender authentication

On top of message signatures and AuthKey checks, the standalone processor reads the
`Security` section from its read-only startup configuration (`state/appsettings.json` when
present, otherwise `appsettings.json`, plus environment variables). The gate covers:
`processorCommand`, `processorScan`, `addCmdProcessor`, `addConnect`, `deleteCmdProcessor`,
`deleteConnect`, `getCmdProcessorSource` and `getConnectSource`.

- Levels are `None`, `Medium`, `High` and `Extreme`; see `docs/security.md` in
  `NetworkMonitorContent` for the full schema and examples.
- This headless process has no interactive approval prompt. Under `Medium` or above, a
  sensitive operation without a matching unexpired `Security:Approvals` rule is denied.
- `High`/`Extreme` also require sender authentication. The processor registers its ECDSA
  P-256 broker key (`state/broker-agent-key.pem`) with `Security:HighAuth:BrokerUrl` after
  authentication and verifies broker assertions against `BrokerPublicKeyPem` or the JWKS URL.
- Configuration is loaded at startup; restart the container/process after changing it.
- See also `NetworkMonitorTrustBroker/README.md` for the broker endpoints and key flow.

## Dynamic connect management
The agent exposes connect management exchanges:
- `addConnect`, `deleteConnect`
- `getConnectList`, `getConnectSource`

These allow runtime creation and inspection of periodic connect types used by monitored hosts.

## Run locally
```bash
dotnet restore
dotnet run --project NetworkMonitorProcessor-debian12.csproj
```

## Processor platform type

Published builds embed a `ProcessorPType` assembly value and report it as
`ProcessorObj.PType` when registering. The Android and Windows projects default
to `Android` and `Windows`. The Linux project maps `linux-x64` to
`Linux-amd64` and `linux-arm64` to `Linux-arm64`; a local Linux build without a
RID reports the generic value `Linux`. Build pipelines can override the value
with `-p:ProcessorPType=<canonical-type>`. Older builds without this metadata
continue to report a blank type.

## Related projects
- `NetworkMonitorLib` for command processors and shared objects.
- `NetworkMonitorService` for API orchestration and processor routing.
- `NetworkMonitorMaui` / `QuantumSecure` for UI hosting the agent.
