# Processor host-configuration reconnect handoff

## Objective

Allow a processor to request its complete current host configuration after its
RabbitMQ consumers have been established or re-established. This fixes missed
`processorQueueDic` updates while a processor is offline, particularly for the
ESP32 parasite-mode hourly Wi-Fi connection.

This work is .NET-first. Do not change `NetworkMonitorService` as part of this
contract.

## Agreed protocol

- Reuse `ProcessorInitObj`; do not introduce another root/message object.
- Add Boolean `RequestHostConfig`, defaulting to `false`.
- A processor publishes its existing `processorReady` message with
  `RequestHostConfig = true` only after RabbitMQ connection/reconnection and all
  command consumers are ready.
- Ordinary per-cycle, wake, command, OTA, shutdown, and initialization ready
  messages leave the flag false.
- Data responds to a flagged, authenticated ready message with a new
  `processorHostConfig` operation containing the complete current non-hidden
  `MonitorIPs` list for that processor. An empty list must be sent and must clear
  stale processor hosts.
- The new operation uses the same backend ML-DSA signing and AuthKey protection
  as `processorInit`, with the signature bound to the operation name
  `processorHostConfig`.
- The processor replaces its host configuration without invoking normal
  initialization. It must preserve dataset identity, `DateStarted`, `PiIDKey`,
  pending readings/backlog, monitoring history, counters, and scheduling state.
- Existing `processorInit` remains responsible for initialization/reset.
- Existing `processorQueueDic` remains the immediate incremental update path.
- No revisions, diffs on the Data side, snapshots, new acknowledgements, or
  frontend changes.

## Normal-init race rule

`processorInit` and `processorHostConfig` may arrive in either order or at the
same time. Processor-side configuration application must serialize them:

- host config first, then normal init: normal init remains authoritative;
- normal init first, then host config: only hosts are refreshed afterward;
- concurrent delivery: one completes before the other mutates state.

Normal initialization is still the only path allowed to reset/start a dataset.

## Current uncommitted implementation

Changes currently exist in three clean-at-start repositories.

### `NetworkMonitorLib`

- `Objects/ServiceMessage/ProcessorInitObj.cs`
  - Added `RequestHostConfig`, backed by a Boolean field defaulting to false.
- `Objects/Repository/Helpers/ProcessorRabbitTopology.cs`
  - Registered `processorHostConfig` as a supported processor operation.
- `Objects/Repository/MessageSecurityPolicyRegistry.cs`
  - Added an ML-DSA processor-command policy for `processorHostConfig`.

### `NetworkMonitorData`

- `Services/DataPublishRepo.cs`
  - Added `ProcessorHostConfig`, publishing through
    `ProcessorRabbitPublisher` so legacy and v2 topology routing are preserved.
- `Services/ProcessorBrokerService.cs`
  - Added `SendHostConfig` to `IProcessorBrokerService` and its implementation.
  - It resolves the processor with its AuthKey, loads all non-hidden hosts for
    the AppID, passes them through the existing `BuildInitMonitorIPs` password
    decryption/copy path, and publishes a `ProcessorInitObj` through
    `processorHostConfig`.
- `Services/RabbitListener.cs`
  - After existing ready-message authentication/topology promotion, a true
    `RequestHostConfig` calls `SendHostConfig`.
  - An unflagged accepted ready now returns success even when no topology
    promotion was required.

### `NetworkMonitorProcessorAgent`

- `Services/PublishRepo.cs`
  - Extended `ProcessorReady` with optional `requestHostConfig = false`.
- `Services/RabbitListener.cs`
  - Added legacy/v2 consumer registration and dispatch for
    `processorHostConfig`.
  - Publishes one flagged ready after `DeclareConsumers` has completed.
  - The new handler verifies the operation-bound backend signature and AuthKey,
    then delegates to `ReplaceHostConfig`.
- `Services/IMonitorPingProcessor.cs`
  - Added `ReplaceHostConfig`.
- `Services/MonitorPingProcessor.cs`
  - Added `_configurationApplyLock` and serialized normal `Init` plus full host
    replacement through it.
  - `ReplaceHostConfig` converts the authoritative list into the existing
    update/delete representation, replaces any queued stale incremental changes,
    and invokes the established queue reconciliation path. This retains existing
    monitor state and pending readings for retained hosts and uses the existing
    delete/removal behavior for absent hosts.

## Review points before accepting the draft

1. Compile all three repositories. The current edits have not yet had a
   successful compile/test run.
2. Check `SendHostConfig` placement and interface mocks after compilation;
   every `IProcessorBrokerService` mock should compile without setup changes,
   but strict mocks need explicit expectations in new tests.
3. Review `ReplaceHostConfig` failure reporting. The existing
   `UpdateMonitorPingInfosFromMonitorIPQueue` returns a message string rather
   than a `ResultObj`, so the draft currently reports success unless an
   exception escapes. Prefer refactoring that helper to return an explicit
   result if persistence failure must be propagated accurately.
4. Confirm overwriting `_monitorIPQueueDic` is the intended precedence rule.
   The draft treats the complete authoritative snapshot as superseding any
   queued incremental changes received earlier. An incremental update received
   afterward remains queued normally.
5. Check readiness publication behavior when `PublishRepo.ProcessorReady`
   catches publication exceptions internally. Consumer declaration still
   succeeds, and a failed request will wait until the next reconnect. Decide
   whether logging-only retry semantics are sufficient.
6. Ensure the flagged ready is not emitted in bootstrap `usersetup` mode. With
   no consumers, `DeclareConsumers` may still complete successfully; add an
   explicit guard if testing shows a bootstrap request is published.
7. Apply repository formatting conventions to all touched files.

## Tests still required

### Shared contract/security

- `RequestHostConfig` defaults to false and JSON round-trips correctly.
- `processorHostConfig` is a supported legacy/v2 operation.
- The security registry requires ML-DSA for the new operation.
- A signature created for `processorInit` cannot validate as
  `processorHostConfig`, and vice versa.

### Data

- Unflagged ready does not request/publish host configuration.
- Flagged authenticated ready publishes one complete host list for only that
  AppID.
- Hidden hosts are excluded.
- An empty list is published.
- Stored passwords pass through the established decryption path.
- Invalid publisher identity produces no host-config publication.
- Existing topology promotion behavior remains intact.

### Processor

- Normal ready calls serialize `RequestHostConfig = false`.
- A successful listener setup/reconnect publishes one flagged ready only after
  consumers are registered.
- Bootstrap mode does not request host configuration.
- Invalid backend signature and invalid AuthKey are rejected.
- A valid complete list adds, updates, and removes hosts.
- An empty list clears all configured hosts.
- Host replacement preserves dataset identity, start time, PiID sequence,
  retained pending readings/history, counters, and scheduling state.
- Normal init and host config are tested in both arrival orders and under
  concurrent invocation; no partial mixed state is observable.
- Existing `processorInit` reset behavior and `processorQueueDic` incremental
  behavior remain unchanged.

## Suggested validation order

1. `git diff --check` in all three repositories.
2. Build and test `NetworkMonitorLib`.
3. Build and test `NetworkMonitorData`.
4. Build and test `NetworkMonitorProcessorAgent`.
5. Run focused signing/topology tests, then full test suites.
6. Inspect all three complete diffs and repository statuses before committing.

No commits have been made for this implementation.
