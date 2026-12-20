# Event log format, version 1

Phoenix Core can record what it does as a machine-readable event log, next to its console
output: node registrations and state changes, task submissions, placement decisions, and every
phase of every task attempt. The log exists for experiments and analysis; the console output is
unaffected by it.

## Turning it on

| Property | Default | Meaning |
| --- | --- | --- |
| `phoenix.eventLog` | not set (off) | File to append events to. Its directory is created if needed. |
| `phoenix.eventLog.heartbeatEvery` | `0` (none) | Record every n-th heartbeat of each node as `node.heartbeat`. |
| `phoenix.eventLog.queueCapacity` | `8192` | Events that may wait to be written before new ones are dropped. |

```bash
./gradlew run -Dphoenix.eventLog=runs/2027-01-15-overhead-01/events.jsonl \
              -Dphoenix.eventLog.heartbeatEvery=12
```

Invalid values stop Core at startup with a message naming the property. With the log on, Core
prints the file and this run's `core` id at startup.

## File format

[JSON Lines](https://jsonlines.org): one JSON object per line, UTF-8, `\n` line ends. The file
is opened for appending, so several Core runs can share one file; the `core` field tells them
apart.

Every event starts with these fields, in this order:

| Field | Type | Meaning |
| --- | --- | --- |
| `v` | integer | Format version, `1`. |
| `seq` | integer | Sequence number within this Core run, from 1. Dropped events also take a number, so a gap means events were lost (see `log.dropped`). |
| `ts` | integer | Wall-clock time the event happened, milliseconds since the Unix epoch (UTC). For relating events to the outside world. |
| `mono` | integer | Monotonic time the event happened, nanoseconds from an arbitrary origin. Only differences within one `core` are meaningful. **Use this for every duration.** |
| `core` | string | Id of this Core run, a random UUID chosen at startup. |
| `type` | string | Event type, below. |

The type-specific fields follow. A field whose value is unknown or does not apply is `null`,
never absent. Numbers that cannot be computed (not finite) are also written as `null`.

Ordering: events are written in `seq` order, except `log.dropped`, which is written as soon as
the writer notices drops and therefore carries a higher `seq` than the event after it. Sort by
`(core, seq)` before analysis.

Identifiers: `task` ids (`task-001`, ...) restart with every Core run, so key tasks by
`(core, task)`. `node` is the node id Core assigned at registration, which a device keeps when
it reconnects. `attemptId` is unique across runs.

## Event types

### `node.registered`

A node registered, or re-registered with its existing id.

| Field | Type | Meaning |
| --- | --- | --- |
| `node` | string | Node id. |
| `name` | string | Display name the device reported. |
| `hardwareClass` | string | `LINUX`, `ANDROID`, `ESP32`, ... |
| `adapter` | string | Adapter type that runs its tasks (`linux`, `android`, `esp32`). |
| `architecture` | string | CPU architecture the device reported. |
| `cpuCores` | integer | Declared CPU cores. |
| `memoryMb` | integer | Declared memory. |
| `capabilities` | array of strings | Declared capabilities, sorted. |
| `reconnect` | boolean | The registration carried an existing node id (HTTP agents that reconnect). |
| `previousState` | string or null | The node's state before this registration, if Core still knew it. |

### `node.state`

A node's state changed. Repeated requests for the state a node is already in are not recorded.

| Field | Type | Meaning |
| --- | --- | --- |
| `node` | string | Node id. |
| `from`, `to` | string | `ONLINE`, `DEGRADED` or `OFFLINE`. |
| `cause` | string | Why, below. |

| `cause` | Extra fields | Meaning |
| --- | --- | --- |
| `heartbeat-resumed` | — | A heartbeat arrived from a node that was not `ONLINE`. |
| `heartbeat-stale` | `silentMs` (integer) | No heartbeat for `silentMs`; Core degrades a node after 20 s and declares it offline after 60 s. |
| `task-failure` | `task`, `reason` (strings) | An attempt on the node failed with a reason that implicates the node. |
| `unspecified` | — | A transition requested without a cause. |

What a device that registers again looks like depends on its transport:

- **MQTT:** Core keeps the device's node and only opens a new session, so there is **no** second
  `node.registered`. The node returns to `ONLINE` with `node.state`, cause `heartbeat-resumed`, at
  its first heartbeat, under the same `node` id.
- **HTTP:** the agent registers with its existing node id: `node.registered` with `reconnect`
  `true` and the node's `previousState`. The record is replaced, so the node is `ONLINE` again
  without a `node.state` event.

### `node.heartbeat`

Every n-th heartbeat of each node, when `phoenix.eventLog.heartbeatEvery` is n > 0. The values
are those the node reported.

| Field | Type | Meaning |
| --- | --- | --- |
| `node` | string | Node id. |
| `n` | integer | How many heartbeats this Core has received from the node, this one included. |
| `cpuPercent` | number | CPU use; negative when the node cannot measure it. |
| `availableRamMb` | integer | Free memory. |
| `activeTasks`, `queueLength` | integer | Tasks running and waiting on the node. |
| `networkLatencyMs` | number | Latency Core holds for the node. |
| `energyCostEstimate` | number | The node's energy cost figure. |

### `task.submitted`

A task entered Core.

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | string | Task id. |
| `taskType` | string | Task type. |
| `cpuCores`, `memoryMb` | integer | Requested CPU cores and memory. |

### `placement.decision`

The placement policy evaluated the candidate nodes for a task. One task can have several
decisions: one per placement attempt, and another if the chosen node changed before it could be
reserved. No decision is recorded when no node is alive with enough unreserved capacity; the
task then waits.

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | string | Task id. |
| `policy` | string | Placement policy, `greedy-cost`. |
| `candidates` | array of objects | Every node the policy evaluated: live, with unreserved capacity for the task, and not already tried for it in this placement cycle. |
| `chosen` | string or null | The chosen node; `null` if no candidate was eligible. |
| `cost` | number or null | The chosen node's total cost. |
| `decisionNs` | integer | Time from receiving the candidates to choosing, nanoseconds, measured on the monotonic clock without any logging. |

Each candidate:

| Field | Type | Meaning |
| --- | --- | --- |
| `node` | string | Node id. |
| `eligible` | boolean | Passes every hard requirement. |
| `failed` | array of strings | The requirements it fails: `cpu`, `memory`, `hardwareClass`, `capabilities`, `latency`. Empty if eligible. |
| `cost` | object or null | For an eligible node: the weighted model's terms `executionTime`, `energy`, `load`, `latency`, and their weighted sum `total`, as computed for this decision. `null` otherwise. |

### `attempt.dispatched`, `attempt.acked`, `attempt.started`

The phases of one attempt to run a task on a node. Each is recorded at most once per attempt.

| Event | When |
| --- | --- |
| `attempt.dispatched` | A transport took responsibility for the attempt and is about to send it. |
| `attempt.acked` | Core first learns the attempt reached the node: its acknowledgement, or any later report, since a start or a result also proves delivery. |
| `attempt.started` | The node acknowledged that execution began. |

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | string | Task id. |
| `attempt` | integer | Attempt number for this task: 1, then 2 for the first retry, ... |
| `attemptId` | string | Unique id of the attempt. |
| `node` | string | The node the attempt was placed on. |
| `fencing` | string | `attempt.dispatched` only: whether the node must echo the attempt id (`ENFORCED`) or not (`LEGACY`). |

### `attempt.finished`

Core has the attempt's result. Recorded once per attempt that reached a transport. A placement
whose transport could not start an attempt at all (for example, a node without a session) has a
`placement.decision` but no attempt events.

| Field | Type | Meaning |
| --- | --- | --- |
| `task`, `attempt`, `attemptId`, `node` | | As above. |
| `outcome` | string | `COMPLETED`, `FAILED`, or `ABANDONED` (the node was declared offline while the attempt was in flight). |
| `status` | string | Result status as reported, `SUCCESS` or `FAILED`. |
| `reason` | string | Failure reason, `NONE` on success: `EXECUTION_ERROR`, `EXECUTION_TIMEOUT`, `DELIVERY_TIMEOUT`, `NODE_UNREACHABLE`, `TRANSPORT_ERROR`, `TRANSPORT_UNAVAILABLE`, ... |

### `task.finished`

The task has its final result: it succeeded, failed in a way that is not retried, or was given
up after waiting or retrying too long.

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | string | Task id. |
| `status` | string | Final result status, `SUCCESS` or `FAILED`. |
| `reason` | string | `NONE` on success, otherwise the failure reason; `NO_ELIGIBLE_NODE` if no node could take it in time. |
| `node` | string or null | The node of the last attempt; `null` when the task was given up while waiting. |

### `log.opened`, `log.dropped`, `log.closed`

| Event | Fields | Meaning |
| --- | --- | --- |
| `log.opened` | `format` (1), `heartbeatEvery`, `queueCapacity` | First event of every Core run, with the settings in force. |
| `log.dropped` | `count` | `count` events were dropped because the queue was full, since the previous `log.dropped`. |
| `log.closed` | `events`, `dropped` | Last event of a Core run that stopped cleanly: how many events this run recorded (this one included) and how many of them were dropped in total. A run without `log.closed` did not stop cleanly, and its last events may be missing. |

Writing never slows Core down: events wait in a bounded queue for one writer thread, and when
the queue is full new events are dropped rather than waited for. If writing to the file fails,
Core reports it once on standard error and keeps running without the log.

## Computing phase timings

All durations come from `mono` differences of events with the same `core`, `task` and, for
attempt phases, `attemptId`:

| Duration | From | To |
| --- | --- | --- |
| Queue time | `task.submitted` | the first `attempt.dispatched` |
| Delivery time | `attempt.dispatched` | `attempt.acked` |
| Start delay | `attempt.acked` | `attempt.started` |
| Execution time | `attempt.started` | `attempt.finished` |
| End-to-end time | `task.submitted` | `task.finished` |
| Placement decision time | | `decisionNs` of `placement.decision` |
| Failure detection | external record of the failure | `node.state` with `to` = `OFFLINE` |
| Time to replacement | the failure | the next `attempt.dispatched` of the same task on another node |

For example, with pandas:

```python
import pandas as pd

e = pd.read_json("events.jsonl", lines=True).sort_values(["core", "seq"])
first = lambda t: e[e.type == t].groupby(["core", "task"]).mono.first()
queue_ms = (first("attempt.dispatched") - first("task.submitted")) / 1e6
e2e_ms = (first("task.finished") - first("task.submitted")) / 1e6
```

## Versioning

Adding an event type, or a field to an existing one, keeps version 1: readers ignore what they
do not know. Removing or renaming a field, or changing its meaning or unit, makes version 2.
