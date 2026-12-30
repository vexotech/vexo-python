# vexo-python

Send events and identifies to [Vexo](https://vexo.co) from your Python backend: purchases, subscription changes, background jobs, anything your app's SDK can't see. Server events land in the same app as your mobile and web events, bill as events, and join the person who has the same distinct id.

- Zero runtime dependencies (Python 3.8 or later; `urllib` and `threading` from the standard library).
- Batches messages on a background thread, flushes on size and on an interval, and flushes when the process exits, within a deadline.
- Retries network errors (including a reply that isn't valid HTTP), `429`, and `5xx` responses (and the messages the API reports as `failed`) with exponential backoff, and honors `Retry-After`.
- Keeps each request under the API's 5 MB body limit, and is safe to create before a fork (gunicorn `--preload`, `multiprocessing`, Celery prefork).

## Install

```bash
pip install vexo-python
```

## Usage

```python
import os
from vexo import Vexo

vexo = Vexo(os.environ["VEXO_API_KEY"])

# Attach traits to the person. Use the same id you pass to identifyDevice() in the app SDK.
vexo.identify("user@example.com", {"plan": "pro", "company": "Acme"})

# Record an event.
vexo.capture("user@example.com", "purchase_completed", {"amount": 49.9, "currency": "USD"})

# Optional: send everything still queued now. It also runs when the process exits.
vexo.shutdown()
```

`capture()` and `identify()` only queue the message, so they never block a request. The client calls `shutdown()` when the process exits normally (at interpreter exit), and sends its queue when a `multiprocessing` child process, such as a `Pool` worker, ends normally (see [Forked workers](#forked-workers)). If your process is killed without a normal exit (for example, `SIGKILL`), queued messages are lost. `shutdown()` gives up after `shutdown_timeout` seconds: it aborts the request in flight and any retry wait, and reports what wasn't sent to `on_error`. A request on the background thread that it can't abort (a DNS lookup, or a connection or TLS handshake that began before `shutdown()` was called) is reported as not sent at the deadline, and isn't sent after it; a request that `shutdown()` makes itself waits for its DNS lookup (see `timeout`). When the deadline ends the wait after a network error, a `429`, or a `5xx`, the batch is reported with what that attempt got, such as its status.

Copy your app's API key from the app's [settings](https://docs.vexo.co/settings/app-settings/app-general-information) in the Vexo dashboard. It's the same key your app SDK uses, so it isn't a secret; see [Security](https://docs.vexo.co/server-side/capture#security).

## Forked workers

You can create the client before your server forks workers. Each child process starts its own sending thread and sends what it queued when it exits normally, and the parent sends only what it queued itself. That covers gunicorn workers and the children of `multiprocessing` and of `multiprocess` (the copy of `multiprocessing` that pathos uses), including a `Pool` worker that `maxtasksperchild` replaces or that ends after `close()` and `join()`. On Python 3.12 and earlier, a `multiprocessing` child started with `fork` or `forkserver` sends its queue as soon as its target returns (for a `Pool` worker, when the pool recycles it or after `close()`), before the child's other threads finish. What those threads capture after that is sent on the flush interval, but what they still have queued when the child exits is lost: join such threads before the target returns. That send gives up after `shutdown_timeout` seconds without aborting a batch that's being sent on the flush interval, so if one is still in flight then, what it leaves unsent is lost without a report to `on_error`. `Pool.terminate()` stops the workers with `SIGTERM`, so what they still queue is lost: call `vexo.flush()` at the end of each task instead. Leaving a `with Pool() as pool:` block calls `terminate()`, and so does `multiprocessing` for a pool that isn't joined when the parent exits or when the pool is garbage-collected, so call `close()` and then `join()`. A worker that ends normally waits for its send, up to `shutdown_timeout`, before the pool can replace it, so with an unreachable API a lower `shutdown_timeout` keeps the pool from running short of workers. A `concurrent.futures.ProcessPoolExecutor` with `max_tasks_per_child` delivers no other results, and queues no new tasks, while it waits for a worker that it replaces, so with one, give the client a low `shutdown_timeout`, such as `1`.

Celery's prefork pool ends a child process without running exit hooks, for example when `--max-tasks-per-child` replaces it, when the pool shrinks, or at a warm shutdown. Shut the client down from Celery's `worker_process_shutdown` signal, which runs in the child just before it exits:

```python
from celery.signals import worker_process_shutdown

@worker_process_shutdown.connect
def shutdown_vexo(**kwargs):
    vexo.shutdown()
```

Celery doesn't guarantee that the signal runs, so to send each task's events as soon as the task ends, call `vexo.flush()` at the end of the task instead.

## Serverless functions

AWS Lambda (like Google Cloud Functions and Azure Functions) freezes your process between invocations and can end it without running `atexit`, so the background thread can't be relied on to send. Create the client once, outside the handler, and call `flush()` before the handler returns:

```python
import os
from vexo import Vexo

vexo = Vexo(os.environ["VEXO_API_KEY"], max_retries=1, timeout=3.0)

def handler(event, context):
    vexo.capture(event["userId"], "order_placed", {"total": event["total"]})
    vexo.flush()  # Send now: Lambda freezes the process once the handler returns.
    return {"statusCode": 200}
```

`flush()` blocks while it sends and retries, so keep `max_retries` and `timeout` small enough to fit your function's timeout. Don't call `shutdown()` in the handler: the client stops accepting messages after it, and the next invocation reuses the same client.

## API

### `Vexo(api_key, **options)`

| Option | Default | Description |
| --- | --- | --- |
| `host` | `https://api.vexo.co` | API base URL: an `http` or `https` URL without a user name or password. With any other value, each batch goes to `on_error` without being sent. One that's empty, only whitespace, or `None` selects the default; any other loses whitespace around it and slashes at its end. |
| `flush_at` | `100` | Send a batch when this many messages are queued (1 to 500). |
| `flush_interval` | `10.0` | Send whatever is queued every this many seconds. `0` turns the timer off, so messages go out only on `flush_at`, `flush()`, and `shutdown()`. |
| `max_retries` | `3` | Retries for network errors, `429`, and `5xx` responses. |
| `max_queue_size` | `10000` | Messages kept in memory; new messages are dropped once it's full. |
| `timeout` | `10.0` | Seconds each network operation may take: connecting to one of the host's addresses, sending, or one read of the response. A response that keeps arriving slowly can take longer in total; `shutdown()` aborts it by half a second after `shutdown_timeout` (except at exit on Python 3.12.0 and 3.12.1, which can't start the thread that aborts it), and starts no connection attempt past that deadline. A DNS lookup isn't bounded by either: it takes as long as the system's resolver allows, though `shutdown()` doesn't wait for one on the background thread. |
| `shutdown_timeout` | `10.0` | How long `shutdown()` keeps sending, in seconds. |
| `on_error` | log to the `vexo` logger | Called with send failures and with messages the server dropped. If it raises, the exception is logged to the `vexo` logger with its traceback and the message of the report it was handling, and sending goes on. A `SystemExit` or `KeyboardInterrupt` isn't caught: raised on the client's thread, it ends that thread, so queued messages go out only when you call `flush()` or `shutdown()`, or at exit; raised in a call of yours, such as `capture()` or `flush()`, it reaches you. |

### `vexo.capture(distinct_id, event, properties=None, timestamp=None, message_id=None)`

Queues an event. `timestamp` is a `datetime` (a naive one is read as UTC) or a pandas `Timestamp`, a `date` (midnight UTC), a NumPy `datetime64`, an ISO 8601 string with an offset, or epoch milliseconds as a number (NumPy's numbers and `Decimal` included), and defaults to the time you call `capture()`. Each of these but a string is sent as integer epoch milliseconds; a NumPy `timedelta64` isn't a time, so it's sent as its string form, which the API rejects. `message_id` defaults to a random UUID; pass your own, such as an order ID, so that Vexo stores the event once even when your code sends it twice.

### `vexo.identify(distinct_id, traits=None)`

Queues an identify. Traits merge into the person's existing traits; a trait set to `None` is removed.

### `vexo.flush()`

Sends everything queued, blocking until the queue is empty. Called from `on_error` while that thread is sending, it returns at once, and the send in progress goes on.

### `vexo.shutdown()`

Stops the background thread and sends everything queued, for up to `shutdown_timeout` seconds. Called from `on_error` while that thread is sending, it returns at once, and the send in progress goes on, by that deadline. To send the queue when the process gets a signal such as `SIGTERM`, have the handler exit, for example `signal.signal(signal.SIGTERM, lambda signum, frame: sys.exit(0))`: the client then shuts down at exit, and sends a batch the exit caught mid-send, which goes back to the queue first. Don't call `shutdown()` or `flush()` from the handler itself: Python's `threading.Event` and `Timer` aren't reentrant from a signal handler, so the call can hang when the signal lands while the client is using one on that thread. The SDK installs no signal handler of its own.

## Errors and dropped messages

The client never raises from `capture()` or `identify()`. Failures go to `on_error`:

- Values that JSON can't encode are sent as strings, in the form every Vexo SDK uses: a `datetime` or a NumPy `datetime64` as an ISO 8601 string in UTC, such as `2026-11-07T12:00:00.000Z` (a naive one is read as UTC), a `date`, or a NumPy `datetime64` in days or a longer unit, as `2026-11-07`, a `Decimal` in plain decimal notation with all its digits (`"0.00000015"`, never `"1.5E-7"`), and a `UUID` as `str()` gives it. A NumPy `bool_` or number, such as an `int64` that pandas hands out, is sent as a JSON boolean or number, and a `float32` with its own digits (`0.1`, not `0.10000000149011612`). A message that still can't be serialized (for example, a circular reference, a `NaN` or infinite float, NumPy float, or `Decimal`, which the API rejects, or pandas or NumPy `NaT`) or that is over 5 MB is dropped when you queue it; the rest of the queue is unaffected. The same happens to a message whose `timestamp` isn't a time that can be sent as epoch milliseconds (a `NaN` or infinite `float` or `Decimal`, pandas or NumPy `NaT`, or a `datetime` outside the range of years 1 to 9999 in UTC), or that has an argument that raises when the SDK truth-tests it or converts it with `str()`, or a value in `properties` or `traits` whose `str()` raises; it arrives as a `VexoError` without `batch`.
- A batch that still fails after the retries, or that the API rejects with a `3xx` or `4xx`, arrives as an exception with `batch` (its messages that the API didn't confirm it stored: any that it dropped were reported before, with `dropped`); a `VexoError` also carries `status`. A `2xx` whose body can't be read counts as a network error, because its lists of dropped and failed messages are lost: when the last attempt gets one, the batch arrives as a `VexoError` without `status` whose message says the batch was sent, with the read error, when there is one, as its `__cause__`; any other status whose body breaks off or times out is handled by its status, and, except after a `3xx`, its message ends with `(body cut off: ...)`. The client never follows a redirect, which could resend the batch as a `GET` without its body or to another address: a `3xx` isn't retried, and its message says to check `host`. A `2xx` whose body isn't the Vexo API's answer (a proxy's or web server's page, say) arrives the same way, with `status`, and isn't retried, since the batch may have arrived; a `2xx` with an empty body counts as delivered. A proxy URL from `http_proxy` or `https_proxy` that Python's `http.client` refuses is reported the same way as a bad `host`, with the reason. After a network error, a `429`, or a `5xx` uses up a batch's retries, the next batches get a single attempt until a request succeeds, so an unreachable API doesn't hold up your process.
- A message the API dropped (for example, properties over 64 KB) arrives as a `VexoError` with `dropped`, a list of `{"message", "reason"}`. Messages the API reports as `failed` are retried, and reported the same way if they still fail. If the shutdown deadline ends the wait before their resend, they arrive in `batch` as not sent.
- Messages still queued at the shutdown deadline arrive as one `VexoError` with `batch`.

Every message carries a `messageId`, so a retried batch is stored once.

## Development

```bash
python3 -m unittest
```

The NumPy, pandas, and `multiprocess` tests are skipped unless those packages are installed, as CI installs them: `python3 -m pip install numpy pandas multiprocess`.

## License

MIT
