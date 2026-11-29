# Processor startup host refresh

A processor that starts from saved state may have missed host changes while it was offline. After local initialization succeeds and the RabbitMQ command consumers are ready, a registered processor requests the current host list once. It can start monitoring from saved state while the reply is in flight. Data-driven `processorInit` already supplies host configuration. RabbitMQ reconnects during a running processor session do not trigger a refresh.

## What went wrong in the first implementation

- The request was placed inside `RabbitListener.DeclareConsumers`. This tied it to consumer setup, including explicit reconnects, before overall setup success was known. Bootstrap could reach that point without any command consumers. RabbitMQ automatic recovery follows a separate path. The requirement was one request on processor-owned startup.
- The listener called `PublishRepo.ProcessorReady` with an undeclared `_rabbitRepo`, so the processor failed to compile with `CS0103`. The configured publisher already belonged to `MonitorPingProcessor`.
- The new `processorHostConfig` operation introduced another command path. Its handler immediately ran host reconciliation from the RabbitMQ delivery path. The existing `processorQueueDic` path already stages changes for the monitoring cycle.
- The replacement method reported success even when the queue helper reported a save failure in its message. The earlier draft therefore could not reliably distinguish a saved refresh from a failed one.

## What shipped

1. Linux and MAUI self-start code call `MonitorPingProcessor.RequestStartupHostConfigAsync` after successful setup. It uses the processor's existing publisher and sends `processorReady` with `ProcessorInitObj.RequestHostConfig = true`. Bootstrap and processors without an AuthKey skip the request.
2. Data checks the flagged request against the processor identity and queries the current non-hidden hosts for the requested AppID. It sends one signed reply on the existing `processorQueueDic` operation using `ProcessorQueueDicObj.ReplaceAllHosts = true`. Both flags are omitted from JSON when false.
3. Under the existing queue lock, the processor turns the reply into ordinary add/update entries and explicit deletes for local host IDs missing from Data's list. If Data has zero hosts, an empty flagged reply produces deletes for any stale local hosts. Later incremental updates can supersede the corresponding queued refresh entries.
4. The existing cycle drains and saves the queued entries. Retained hosts follow the existing in-place update path. Ordinary queue messages and the existing init/reset path keep their behavior. The refresh uses the current message classes, routes, signing, and dependency wiring.

## Commits and verification

| Repository | Commit | Verification |
| --- | --- | --- |
| NetworkMonitorLib | `0e7f6b3` | 716 tests passed |
| NetworkMonitorData | `503a11f` | 308 tests passed, 2 skipped |
| NetworkMonitorProcessorAgent | `c19d9c3` | 63 tests passed |
| NetworkMonitorMaui | `15eafb6` | Android build passed |

The tests cover startup publication for a registered processor, Data's authorization checks, an empty flagged reply, ordinary empty messages, and a later incremental update taking precedence. A live RabbitMQ startup round trip and the overlap between a pending refresh and a Data-driven init were not verified.
