# StdEventHdrPublisher Release Notes

| Version | Date | Author | Notes |
| ------- | ---------- | ------ | --------------- |
| 1.1.0 | 2026-08-26 | Rolando Salangsang | Bug fixes — record status, index alignment, error counting |
| 1.0.0 | 2026-06-25 | Rolando Salangsang | Initial Release |

## Latest Changes

### Critical — Batch Record-to-Future Index Alignment

- Replaced index-based correlation (`batch.get(i)` / `futures.get(i)`) in `StdHeaderPublisher` with a `Map<Future<Boolean>, QueueRecord>`.
- Previously, records with `statusError` were skipped via `continue` but had no corresponding placeholder in the futures list, causing `batch.get(i)` to return the wrong `QueueRecord` for `futures.get(i)`.
- This could result in a successful Kafka publish marking the wrong database record as processed, potentially publishing bad data or leaving records in an inconsistent state.

### High — Error Status and Error Message Persisted on Failed Records

- Added `setRecordError()` method in `ExtractTask` that uses reflection to call `setStatus(QueueRecord.statusError)` and `setErrMsg(String)` on the `QueueRecord`.
- Called in all three failure paths: Kafka publish failure, SQL exception during extraction, and general exception.
- Failed records are now properly marked with error status and a descriptive error message before `updateProcessed()` is called, ensuring the database reflects the failure.

### Medium — All Fetched Records Passed to `updateProcessed()`

- Records arriving from `getBatch()` with `statusError` (previously-failed records from earlier poll cycles) are now collected in a `preErrorRecords` list and included in the call to `updateProcessed()`.
- This allows `queueManager.updateStatus()` to mark these permanently-failed records as processed, preventing them from being returned on every subsequent poll cycle.
- The `updateProcessed()` call now receives all three categories: successes, failures, and pre-error records.

### Medium — KafkaPublisher Error Count Double-Counting Fixed

- Added `AtomicBoolean` counter guard in `KafkaPublisher.publish()` to prevent the same error from being counted twice when `awaitSend=true`.
- Previously, a failed Kafka send would increment `errorCount` both in the send callback and in the outer `catch` block (when `future.get()` threw).
- The first path to reach the counter (callback or `future.get()` exception handler) now claims it via `compareAndSet`, preventing duplicates.

### Medium — Synchronous Fallback Exception Tracked

- When task submission is rejected and `task.call()` throws during synchronous fallback in `StdHeaderPublisher`, the record is now tracked with a `CompletedFuture(false)` instead of being silently dropped.
- This ensures the failed record flows to `updateProcessed()` with its error status set, and the batch error count is accurate.

### Kafka Byte Array Publishing

- Updated `KafkaPublisher` to publish `byte[] valueBytes` directly as the Kafka record value.
- Changed the Kafka producer value type to `byte[]` and configured `ByteArraySerializer` for `value.serializer`.
- Removed value JSON parsing/normalization from the active publish path so the original payload bytes are preserved.
- Updated send-failure logging to report `valueSizeBytes`.

### Logging Rollover Configuration

- Parameterized Log4j2 rollover settings through `application.properties`.
- Added size-based rollover with `logging.file.max.size`.
- Added retention controls with `logging.file.max.count` and `logging.file.max.age`.
- Updated archived log naming to include an index and gzip compression:
  `application-%d{yyyy-MM-dd}-%i.log.gz`

- Added cleanup for old rolled log files matching `logging.file.delete.glob`.

### Application Stop Script

- Added `stop` to shut down the running `StdEventHdrPublisher` application without manually finding the process ID.
- Uses the `.StdEventHdrPublisher.pid` file when available.
- Falls back to finding the Java process by application class name:
  `com.seagate.fis.stdEventPublisher.app.StdHeaderPublisher`
- Sends a normal termination signal and waits up to 30 seconds.
- Does not use `kill -9` by default.
- Removes the PID file after a successful stop.

### Background Start Script

- Updated `startbg` to write the Java process ID to `.StdEventHdrPublisher.pid`.
- Added duplicate-start protection when the application is already running.
- Redirects background console output to `/dev/null` so Log4j remains the single application log path.
- Removes stale PID files when the saved process is no longer running.

### Foreground Start Script

- Updated `start` to use `exec java` so `startbg` records the actual Java process ID.
- Corrected the `MAIN_CLASS` value.
- Moved JVM options before the main class so Java applies them as JVM options.

### Git Ignore Updates

- Added generated runtime file to `.gitignore`:
  - `.StdEventHdrPublisher.pid`

## Usage

```bash
./start
./startbg
./stop
```

If needed:

```bash
chmod +x start startbg stop
```

## Notes

- `stop` is intended for graceful shutdown.
- If the application does not stop within 30 seconds, the script exits with an error and reports the still-running PID.
- The stop script verifies that the PID belongs to this application before stopping it.

---

Seagate Internal
