# Pull agent protocol (HTTP)

Agents that cannot be reached directly, typically Android devices behind NAT,
take part by **polling**: every request goes from the agent to Core's HTTP
gateway (port `8080` by default). This is the original Android transport (v0.2).
Push agents use the same registration and heartbeats
([push protocol](linux-agent-protocol.md)); MQTT agents carry the same
information over a broker ([MQTT/TLS protocol](mqtt-agent-protocol.md)).

This transport has no TLS, authentication or enrollment. Use it on trusted
networks only.

## Register

`POST /register`

```json
{
    "deviceId": "android-<stable-id>",
    "displayName": "samsung-SM-S916B",
    "hardwareClass": "ANDROID",
    "architecture": "arm64-v8a",
    "cpuCores": 8,
    "memoryMb": 7072,
    "adapterType": "android",
    "capabilities": [],
    "protocolFeatures": ["attempt-id"]
}
```

Phoenix responds with its assigned node identity. `capabilities` are scheduling
tags; `protocolFeatures` announces optional protocol behaviour (see
[Attempt identity and fencing](#attempt-identity-and-fencing)).

## Heartbeat

`POST /heartbeat`

```json
{
    "deviceId": "android-...",
    "cpuUsagePercent": -1.0,
    "availableRamMb": 1878,
    "activeTasks": 0,
    "queueLength": 0,
    "networkLatencyMs": 40.0,
    "energyCostEstimate": 3.0
}
```

`-1` means the platform cannot provide trustworthy CPU telemetry. Phoenix does
not treat a fabricated number as a measurement; an omitted `cpuUsagePercent` is
treated the same way.

## Task polling

`GET /tasks/poll?deviceId=android-...`

When work is waiting:

```json
{
    "taskId": "task-001",
    "type": "Monte-Carlo-Pi",
    "samples": 2000000
}
```

Nodes that announced `attempt-id` also receive `attemptId` and `attemptNumber`.
When no work is waiting, the normal response is `204 No Content`.

## Execution start acknowledgement (optional)

`POST /tasks/started`

```json
{ "taskId": "task-001" }
```

Sent by the agent right after it begins executing a task it polled. It is
**optional**: agents that never send it keep working, and Phoenix simply
reports the start as unacknowledged. Returns `404 unknown_task` for a task
that has not been delivered.

## Result submission

`POST /results`

```json
{
    "taskId": "task-001",
    "status": "SUCCESS",
    "outputData": "Computed Monte-Carlo pi ~= 3.1417",
    "executionTimeMs": 230
}
```

A result is accepted only for a task whose current attempt has actually been
delivered to a node. A late result for an attempt Phoenix already gave up on
(or re-queued elsewhere) is answered with `404 unknown_task`.

## Attempt identity and fencing

Core tracks every execution attempt internally. To reject a late message from
an old attempt even after the task was re-delivered to _another_ node (or after
a Core restart reused the same task id), the node has to echo an identity back.
Whether it can is **negotiated per node at registration**, through
`"protocolFeatures": ["attempt-id"]`.

| Node announced   | Fencing mode | What Core does                                                                                             |
| ---------------- | ------------ | ---------------------------------------------------------------------------------------------------------- |
| `attempt-id`     | `ENFORCED`   | Sends `attemptId` with each task; **rejects** any `/tasks/started` or `/results` without the right id      |
| nothing (legacy) | `LEGACY`     | Sends no extra fields (the agent never sees an unknown field); accepts reports without an id, **unfenced** |

```json
{
    "taskId": "task-001",
    "type": "Monte-Carlo-Pi",
    "samples": 2000000,
    "attemptId": "3f6c1b7e-9a1d-4c52-8a0e-5d2b7f61c9aa",
    "attemptNumber": 2
}
```

```json
{ "taskId": "task-001", "attemptId": "3f6c1b7e-9a1d-4c52-8a0e-5d2b7f61c9aa", "status": "SUCCESS", "outputData": "..." }
```

| Field           | Role                                                                                                             |
| --------------- | ---------------------------------------------------------------------------------------------------------------- |
| `attemptId`     | The identity: an opaque, globally unique string. Agents must echo it back **verbatim** and must not interpret it |
| `attemptNumber` | 1, 2, 3 ... for the task. Informational only; Core never uses it to match a report                               |

Task ids restart at `task-001` every time Core starts and attempt numbers
restart at 1 for every task, so neither is unique; the `attemptId` is.
`protocolFeatures` is separate from `capabilities` (scheduling tags), unknown
feature names are ignored, and registering again replaces the announced
features (a downgraded agent is treated as legacy again).

**What is and is not guaranteed.** The mode belongs to the _current attempt_:

- `ENFORCED` current attempt: a late report from any earlier attempt is
  rejected, whether it carries an old id or none. A legacy agent's zombie
  result therefore cannot complete a retry that runs on an upgraded node.
- `LEGACY` current attempt: a report with a **wrong** id is still rejected, but
  a report with **no** id cannot be told apart from the current attempt's.
  This is the one remaining gap; it exists only while an agent has not been
  upgraded.

Legacy agents are visible: Core logs a `WARNING ... LEGACY agent` at
registration, a `WARNING accepted UNFENCED result` for every result it accepts
without an id, and counts them (`TaskQueueService.unfencedResultCount()`). The
push transport is fenced by the HTTP connection itself (the result is the
response to that very request); it receives the id for the node's own logs.

To forbid the gap outright, start Core with `-Dphoenix.requireAttemptId=true`:
agents that do not announce `attempt-id` are then refused at registration
(`400 attempt_id_required`). It is **off by default**.

Over MQTT there is no legacy mode: every attempt is fenced and agents must
echo the attempt id ([details](mqtt-agent-protocol.md#tasks)).

## Limits

Request bodies are limited to 64 KiB; larger requests are answered with `413`.
