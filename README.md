# rupert-prosumer

rupert-prosumer provides reusable Kafka producer/consumer/admin helpers for Rupert services.

It includes:

- A base prosumer class for sending and consuming events.
- A Kafka admin client wrapper for create/list/delete topic operations.
- A logger wrapper around Loguru.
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

- `RupertLogger` in `rupert_prosumer/rupert_logger.py`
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
  - The canonical module is `rupert_prosumer.rupert_logger`. The legacy `rupert_logger` shim, when the repository directory is on `sys.path`, resolves to the same module and ownership registry. The package works with either the repository or its parent first on `sys.path`, and with the existing deployment layout that copies this repository into `site-packages/rupert_prosumer`. Logger and config imports do not load Kafka clients; requesting a client requires `confluent-kafka`.
  - Shutdown recovery depends on Loguru's private file-sink implementation. Only Loguru 0.7.3 is supported and checked at import time; update the compatibility adapter and rerun the shutdown regressions before changing this requirement.
  - Ownership does not coordinate separate processes, external Loguru sinks, or aliases created after a sink is registered. Configure those separately to avoid rotation and retention conflicts.
  - Construction and reconfiguration reject existing non-regular destinations and validate files without creating them; they check the nearest existing parent for new destinations. Actual sink opens, including delayed opens and rotation, use nonblocking opens and reject non-regular files. Later filesystem changes or permissions can still make an open fail; protect log directories from untrusted changes.
  - Newly created log files use mode `0666`, filtered by the process umask; opening existing files does not change their permissions.
  - File writes are synchronous and can block the caller; they do not provide Loguru's queued multiprocess serialization. Write and configuration errors raise `RuntimeError` with the original error as the cause rather than printing to stdout.
  - Log records identify the application caller of the level method, including its file, function and line. Loguru activation uses the Rupert logger module as before, so disabling a different caller module does not suppress Rupert records. Loguru's global patcher and sink filters see the caller metadata.
  - The configured `level` filters Rupert records before they reach any Loguru sink. Loguru's existing stderr sink and other application-installed sinks remain active and may receive records at or above that level, subject to their own filters. Configure those sinks at application startup if a different console policy is required.

- `RupertConfig` in `rupert_prosumer/rupert_config.py`
  - JSON config loading/reloading helper.

- `drain_kafka_topic.py`
  - CLI script that consumes and commits offsets to clear unread messages for a topic/group.

## Required Modules

External Python packages:

- `beartype`
- `confluent-kafka`
- `loguru==0.7.3` (also pin this version in deployment environments; other versions are rejected)
- `behave` (for BDD tests under `features/`)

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
    "topics": {
      "topic_one": "rupert.topic.one",
      "topic_two": "rupert.topic.two"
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

`listen(...)` expects `self.consumer_cfg` to be set before use.

```python
import json
from rupert_prosumer import RupertProsumer


class ConsumerService(RupertProsumer):
    def __init__(self, config_file: str):
        super().__init__(config_file)
        self.consumer_cfg = self.config["kafka"]["connection"] | self.config["kafka"]["consumer"]

    def process_event(self, consumer_message) -> None:
        raw = consumer_message.value().decode("utf-8")
        event = json.loads(raw)
        self.logger.info(f"Received event: {event}")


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

- Draining clears unread messages for the selected consumer group by advancing committed offsets.
- It does not delete messages from the Kafka topic itself.

## Operational Notes

- `send(...)` expects bytes payloads. Use `serialize_to_json(...)` + `.encode("utf-8")` for JSON events.
- `serialize_to_json(...)` is intended for JSON-serializable dict payloads.
- `listen(...)` loops until `stop()` is called.
- `logging.allow_sensitive_trace_payloads` is `false` by default. Set it to `true` only for urgent, short-lived debugging/testing windows.
- Raw payload trace output is safelisted: configure `logging.trace_payload_allowed_fields` by topic key (or `*`) to control which fields may be logged.
