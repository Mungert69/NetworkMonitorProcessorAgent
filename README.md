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

## Related projects
- `NetworkMonitorLib` for command processors and shared objects.
- `NetworkMonitorService` for API orchestration and processor routing.
- `NetworkMonitorMaui` / `QuantumSecure` for UI hosting the agent.
