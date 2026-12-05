# rupert-prosumer

rupert-prosumer provides reusable Kafka producer/consumer/admin helpers for Rupert services.

It includes:

- A base prosumer class for sending and consuming events.
- A Kafka admin client wrapper for create/list/delete topic operations.
- Standalone configuration and logger dependencies.
- A utility script to drain unread messages for a consumer group.

## Module Overview

- `RupertProsumer` in `rupert_prosumer/rupert_prosumer.py`
  - Loads config and logger.
  - Sends bytes to Kafka with `send(topic, event_bytes)`.
  - Consumes with `listen(topic)` and delegates message handling to `process_event(...)`.
  - Converts dict payloads to JSON with `serialize_to_json(event)`.
  - Call `close()` after the service is no longer needed. `listen()` closes its logger on exit, including on errors.

- `RupertProsumerAdminClient` in `rupert_prosumer/rupert_prosumer.py`
  - `initialize()` to create topics from config.
  - `get_topics()` to retrieve topic metadata.
  - `reset()` to delete topics from config.
  - Call `close()` after the client is no longer needed.
  - If initialization and logger cleanup both fail, construction raises `AdminInitializationCleanupError`. Its `initialization_error` and `cleanup_error` preserve both failures, and its `logger` can be retained to retry `close()` after the cleanup problem is resolved.
  - If reporting an initialization failure also fails, `AdminInitializationError` preserves the Kafka error as its cause and exposes the reporting failure as `logging_error`. If cleanup fails too, it is available as `AdminInitializationCleanupError.initialization_error`.

- `RupertLogger` in the [rupert_logger repository](https://github.com/mymadlab/rupert_logger)
  - Loguru-backed logger setup and level helpers (`trace`, `debug`, `info`, `success`, etc.).
  - Call `close()` when you no longer need the logger's file sink. It removes only that sink; repeated successful calls are safe. Logging after closing raises `RuntimeError`; `reinit(config)` can reopen the logger.
  - `reinit(config)` replaces the file sink. If validation rejects the new configuration, the previous settings and sink stay active, without creating the candidate file or directories. If registering a replacement fails after the old sink was stopped, the logger remains closed and retains its previous configuration.
  - `config` returns a shallow snapshot and cannot be assigned; modify a copy and pass it to `reinit()` to change the active logging level or destination.
  - `logger_id` is the read-only tracked Loguru handler ID, or `None` when no ID is tracked. It is not a live activity check: external removal leaves the ID unchanged until wrapper cleanup.
  - If stopping a sink fails during `close()` or `reinit()`, the logger retains ownership of its old destination and rejects logging and reconfiguration. Correct the underlying error and retry `close()`; ownership is released only after cleanup succeeds. Callers must retain the logger so they can retry.
  - If rotation fails, the triggering write fails. The next write or sink shutdown resumes the interrupted rotation before proceeding. The next write uses the newly opened file without a second rotation; the failed record is not automatically replayed. If shutdown also fails, retry `close()` before reinitializing.
  - Removing the owned sink through global Loguru configuration disables this logger. Logging then raises `RuntimeError`; call `close()` to finish cleanup and release ownership before reinitializing or creating another owner.
  - Logging, reconfiguration, and closing are serialized per logger instance. Reconfiguration opens the replacement file on its first subsequent log message, after the old sink's retention has run.
  - Callable `rotation` and `retention` policies are not supported; use Loguru's non-callable policy values. This prevents callbacks from re-entering logger operations while Loguru holds its non-reentrant locks.
  - Application-installed Loguru sink callbacks, filters and formatters must not construct a `RupertLogger` or call its logging, lifecycle or `config` methods, even on another instance. These operations can deadlock with Loguru's handler locks. Synchronous callbacks invoked by a Rupert logging call are rejected with `RuntimeError` before acquiring a Rupert lock; Loguru may catch that exception according to the handler's `catch` setting. This guard cannot detect callbacks invoked by direct Loguru calls or queued handlers, which must also obey the restriction.
  - Relative paths, including Loguru `{time}` templates, are anchored to the working directory at configuration time; later working-directory changes do not redirect writes or retention.
  - Within one process, each static log file has one `RupertLogger` owner. Resolved path aliases, existing hard links, and paths matching another owner's Loguru retention patterns are rejected. Ownership comparisons conservatively ignore case and Unicode normalization, even on case-sensitive filesystems. Close the owner to release the path. A path containing a Loguru formatting field (such as `{time}`) requires exclusive ownership against all other `RupertLogger` instances in that process.
  - Import `RupertLogger` from `rupert_logger` and `RupertConfig` from `rupert_config`; the prosumer no longer re-exports either class or provides their old module aliases.
  - Shutdown recovery depends on Loguru's private file-sink implementation. Only Loguru 0.7.3 is supported and checked at import time; update the compatibility adapter and rerun the shutdown regressions before changing this requirement.
  - Ownership does not coordinate separate processes, external Loguru sinks, or aliases created after a sink is registered. Configure those separately to avoid rotation and retention conflicts.
  - Construction and reconfiguration reject existing non-regular destinations and validate files without creating them; they check the nearest existing parent for new destinations. Actual sink opens, including delayed opens and rotation, use nonblocking opens and reject non-regular files. Later filesystem changes or permissions can still make an open fail; protect log directories from untrusted changes.
  - Newly created log files use mode `0666`, filtered by the process umask; opening existing files does not change their permissions.
  - File writes are synchronous and can block the caller; they do not provide Loguru's queued multiprocess serialization. Write and configuration errors raise `RuntimeError` with the original error as the cause rather than printing to stdout.
  - Log records identify the application caller of the level method, including its file, function and line. Loguru activation uses the Rupert logger module as before, so disabling a different caller module does not suppress Rupert records. Loguru's global patcher and sink filters see the caller metadata.
  - The configured `level` filters Rupert records before they reach any Loguru sink. Loguru's existing stderr sink and other application-installed sinks remain active and may receive records at or above that level, subject to their own filters. Configure those sinks at application startup if a different console policy is required.

- `RupertConfig` in the [rupert_config repository](https://github.com/mymadlab/rupert_config)
  - JSON config loading/reloading helper.

- `drain_kafka_topic.py`
  - CLI script that consumes and commits offsets to clear unread messages for a topic/group.

## Required Modules

External Python packages:

- `rupert-config` and `rupert-logger` (install both standalone repositories)
- `beartype`
- `confluent-kafka`
- `loguru==0.7.3` (also pin this version in deployment environments; other versions are rejected)
- `behave` (for BDD tests under `features/`)

Configuration and logger module regression scenarios now live in their
respective repositories. This repository keeps prosumer logger lifecycle and
standalone-package integration scenarios in `features/prosumer_logger.feature`.

For local development with sibling checkouts, install the standalone packages
into the same virtual environment before running this repository:

```bash
python -m pip install -e ../rupert_config -e ../rupert_logger
```

For deployments that copy this repository to `site-packages/rupert_prosumer`,
also install the standalone packages in that environment. Remove old
`rupert_config.py` and `rupert_logger.py` files from both
`site-packages/rupert_prosumer/` and its `rupert_prosumer/` subdirectory;
otherwise they can shadow the standalone packages or preserve removed aliases.

## Configuration

Create a JSON config file:

```json
{
  "kafka": {
    "connection": {
      "bootstrap.servers": "localhost:9092"
    },
    "consumer": {
      "group.id": "rupert-consumer-group",
      "auto.offset.reset": "earliest"
    },
    "dead_letter_topic": "dead_letter",
    "topics": {
      "topic_one": "rupert.topic.one",
      "topic_two": "rupert.topic.two",
      "dead_letter": "dead.letter.queue"
    }
  },
  "logging": {
    "rotation": "10 MB",
    "retention": "7 days",
    "level": "INFO",
    "allow_sensitive_trace_payloads": false,
    "trace_payload_allowed_fields": {
      "*": ["event", "event_id", "device_id"]
    }
  }
}
```

## Usage Examples

### 1) Producer Example

```python
import asyncio
from rupert_prosumer import RupertProsumer


class ProducerService(RupertProsumer):
    def __init__(self, config_file: str):
        super().__init__(config_file)


svc = ProducerService("./settings.json")
try:
    event = {"event": "order_created", "order_id": 12345}
    payload = svc.serialize_to_json(event)
    asyncio.run(svc.send("topic_one", payload.encode("utf-8")))
finally:
    svc.close()
```

### 2) Consumer Example

`listen(...)` builds its own consumer configuration from `kafka.connection` and
`kafka.consumer`. Configure `kafka.dead_letter_topic` as a topic name or a key
in `kafka.topics`, and ensure that topic exists before listening.

```python
import json
from rupert_prosumer import RupertProsumer


class ConsumerService(RupertProsumer):
    def process_event(self, consumer_message) -> None:
        raw = consumer_message.value().decode("utf-8")
        event = json.loads(raw)
        self.logger.info(
            f"Received event: topic={consumer_message.topic()} "
            f"partition={consumer_message.partition()} offset={consumer_message.offset()}"
        )


svc = ConsumerService("./settings.json")
svc.listen("topic_one")
```

### 3) Kafka Admin Example

```python
from rupert_prosumer import RupertProsumerAdminClient


admin = RupertProsumerAdminClient("./settings.json")
try:
    # Create all topics listed in kafka.topics
    admin.initialize()

    # Read topic metadata
    topics = admin.get_topics()
    print(list(topics.keys()))

    # Delete all topics listed in kafka.topics
    # admin.reset()
finally:
    admin.close()
```

### 4) Drain Unread Messages for a Consumer Group

Use the CLI utility to consume and commit offsets until the topic is drained:

```bash
python drain_kafka_topic.py \
  --config-file ./settings.json \
  --topic topic_one
```

With consumer group override:

```bash
python drain_kafka_topic.py \
  --config-file ./settings.json \
  --topic rupert.topic.one \
  --group-id maintenance-drain-group
```

Important:

- Stop other consumers in the group before draining. The drainer requires an
  exclusive assignment of every topic partition and fails if ownership changes.
  Successfully committed offsets are not rolled back if a later error occurs.
- It does not delete messages from the Kafka topic itself.
- The drainer waits up to `--assignment-timeout` seconds (default 30) for
  partition assignment before counting idle polls. A partial assignment or
  rebalance after assignment fails the operation. Fatal errors stop immediately;
  other Kafka message errors stop at `--max-errors` consecutive errors (default 5).
  Idle polls are a heuristic, not a snapshot of concurrent writes: quiesce
  producers as well if a completely empty backlog is required.

## Operational Notes

- `send(...)` expects bytes payloads. Use `serialize_to_json(...)` + `.encode("utf-8")` for JSON events.
- Arguments to `send()` and `listen()` must be nonempty ASCII topic names or
  keys containing only letters, digits, `.`, `_` or `-`, at most 249 characters;
  `.` and `..` are not accepted. This also keeps log paths under the configured directory.
- Once Kafka confirms `send(...)`, later producer or success-log failures raise
  `ConfirmedDeliveryError`, with `delivery_confirmed == True` and an `errors`
  tuple. Do not retry the event as an undelivered send in that case. Before
  confirmation, a delivery error can still be ambiguous; use idempotent event
  handling when duplicates matter.
- After delivery has been observed, task cancellation during polling, flushing,
  or cleanup is also reported as `ConfirmedDeliveryError`, with the cancellation
  in `errors`. Producer cleanup is shielded and awaited even after cancellation;
  it can therefore delay cancellation until cleanup finishes. Cancellation before
  delivery is observed remains an unconfirmed, potentially ambiguous outcome.
- Producers and dead-letter delivery require `acks=all` (or `-1`); this is set
  automatically when omitted and conflicting top-level or `default.topic.config`
  settings are rejected. `acks=all` alone does not provide replication: configure
  topic replication and broker `min.insync.replicas` for the durability needed.
  The built-in topic initializer creates topics with replication factor one.
- `serialize_to_json(...)` is intended for JSON-serializable dict payloads.
- `listen(...)` loops until `stop()` is called. It disables automatic commits
  and offset storage; explicitly configured values for either
  `enable.auto.commit` or `enable.auto.offset.store` must be Boolean `false`.
  It commits each message synchronously after `process_event()` returns.
  Handlers must raise on failures: a normal return means successful processing,
  even if a handler swallowed an error or delegated work to another process.
  Sequential calls can restart the same instance; overlapping `listen()` calls
  on one instance are rejected.
- On a handler exception, the original value and key are sent to the configured
  dead-letter topic before the source offset is committed. Original headers
  are retained, with `rupert.source.topic`, `rupert.source.partition`,
  `rupert.source.offset` and `rupert.error.type` added; exception text is not
  included. The dead-letter topic must differ from the source. DLQ delivery and
  offset commit are retried up to the consecutive-error limit, without polling
  another record; exhaustion stops the consumer. Poll, message and processing
  failures also count toward that limit, and successful processing resets it.
- Processing exception logs include only exception type and source metadata by
  default. Setting Boolean `logging.allow_sensitive_processing_errors` to
  `true` additionally logs exception text, which may contain secrets or payloads.
  Use this only temporarily with appropriately protected log sinks and files.
- The source and DLQ writes are not transactional. A crash, rebalance, timeout,
  or uncertain commit can redeliver a source event or duplicate a DLQ record.
  This is at-least-once handling, not exactly-once processing: handlers and DLQ
  consumers should be idempotent, and DLQ consumers should protect payloads and
  headers as they would the original data. Existing consumer configurations must
  add `kafka.dead_letter_topic` before upgrading.
- `init_topics.py` no longer prints the loaded configuration or supports
  `--compact`; this avoids exposing credentials.
- Broker integration scenarios run only when `kafka_boostrap_servers` is set;
  they include production API coverage of DLQ delivery and source offsets.
  Other Kafka scenarios exercise production APIs with mocked Kafka clients.
- `logging.allow_sensitive_trace_payloads` is `false` by default. Set it to `true` only for urgent, short-lived debugging/testing windows.
- Raw payload trace output is safelisted: configure `logging.trace_payload_allowed_fields` by topic key (or `*`) to control which fields may be logged.
