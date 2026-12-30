"""Send server-side events and identifies to Vexo. Standard library only."""

import atexit
import calendar
import functools
import http.client
import importlib
import json
import logging
# Imported for their effects: _register_exit_sends finds multiprocessing in sys.modules, and the exit hook that
# multiprocessing.util registers as it's imported runs after every client's shutdown().
import multiprocessing  # noqa: F401
import multiprocessing.util  # noqa: F401
import numbers
import os
import random
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

__all__ = ["Vexo", "VexoError"]
__version__ = "0.1.2"

DEFAULT_HOST = "https://api.vexo.co"
# The server rejects a batch of more than 500 messages or a body over 5 MB.
MAX_BATCH_SIZE = 500
MAX_BODY_BYTES = 5 * 1024 * 1024
BATCH_ENVELOPE_BYTES = len('{"batch":[]}')
MAX_BACKOFF_SECONDS = 30.0
# Slack past the shutdown deadline: how long shutdown() waits for the worker to report the batch whose request it
# aborted, and how long a send on shutdown()'s own thread may run before its request is aborted.
ABORT_GRACE_SECONDS = 0.5
SHUT_DOWN = "vexo: the client is shut down; message dropped"
_NOT_SENT = "vexo: shutdown deadline reached before the batch was sent"
# The packages whose child processes end with os._exit, so the exit send runs as one of their finalizers.
# multiprocess is a copy of multiprocessing that pickles with dill (pathos uses it).
MULTIPROCESSING_PACKAGES = ("multiprocessing", "multiprocess")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

log = logging.getLogger("vexo")


class VexoError(Exception):
    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class _UnreadResponse(VexoError):
    """A 2xx whose body couldn't be read: a network error (SPEC C25), although the API took the batch."""


class Vexo:
    """A client that queues messages and sends them in batches from a background thread."""

    def __init__(self, api_key, host=DEFAULT_HOST, flush_at=100, flush_interval=10.0, max_retries=3,
                 max_queue_size=10000, timeout=10.0, shutdown_timeout=10.0, on_error=None):
        if not api_key:
            raise ValueError("vexo: an API key is required")
        if isinstance(api_key, str):
            # A key read from a file or an environment variable often ends with a newline, which no header allows. A
            # key of only whitespace is accepted, as before: an error here could stop a program that starts today, and
            # the API rejects each batch it sends, which reaches on_error.
            api_key = api_key.strip()
        self.api_key = api_key
        # A host that's empty, only whitespace, or None (an unset environment variable) selects the default. Any other
        # loses whitespace around it and slashes at its end, in any mix, as a .env file can leave them, which would land
        # in the path; one of only slashes isn't a URL (SPEC W3).
        host = str(host or "").strip()
        self.host = host.rstrip("/ \t\n\r\v\f") if host else DEFAULT_HOST
        self.flush_at = max(1, min(flush_at, MAX_BATCH_SIZE))
        self.flush_interval = flush_interval
        self.max_retries = max_retries
        self.max_queue_size = max_queue_size
        self.timeout = timeout
        self.shutdown_timeout = shutdown_timeout
        self.on_error = on_error or (lambda error: log.error("%s", error))

        self._closed = False
        self._deferred = {}  # by thread: a signal handler's flush() or shutdown() that capture() makes once it can
        # Set by a batch that used up its retries: later batches get one attempt until a request succeeds.
        self._circuit_open = False
        self._deadline = None
        # Hands each connection's socket to the client, so that shutdown() can abort the request in flight.
        self._opener = urllib.request.build_opener(_NoRedirects(),
                                                   _TrackedHTTPHandler(self._track, self._request_time_left),
                                                   _TrackedHTTPSHandler(self._track, self._request_time_left))
        self._reset_state()
        # A multiprocessing child process started with fork or forkserver doesn't run the atexit hooks it inherits,
        # and before Python 3.13 it runs none, so a finalizer covers it. register_after_fork adds one for a client that
        # exists when multiprocessing starts the child: inherited through fork, or created while a forkserver child
        # imports the main module. This call adds one for a client created after that, as in a Pool initializer. A
        # spawn child ends with sys.exit, so its atexit hook shuts the client down in any case.
        self._exit_sends = set()
        self._register_exit_sends()
        # atexit shuts the client down at exit in the usual order: before the exit hooks registered earlier, such as
        # one that closes what on_error writes to. A forked child (gunicorn) that ends with sys.exit runs it too.
        # Registered after the exit sends, whose import of a package's util adds that package's exit hook, which
        # runs its finalizers (a Queue's close, say): the client shuts down before it. A package imported after the
        # client registers its hook later, so its finalizers run first; moving this hook then would move it ahead of
        # the app's own hooks registered after the client, which may capture at exit.
        atexit.register(self.shutdown)
        if hasattr(os, "register_at_fork"):
            # A package imported after the client was created gets the exit send before it forks a child. A forked
            # child gets its own thread and locks; the parent keeps sending what it queued before the fork.
            os.register_at_fork(before=self._register_exit_sends, after_in_child=self._reset_state)

    def _register_exit_sends(self):
        """Register the exit send with each multiprocessing package that's imported, once per package."""
        for name in MULTIPROCESSING_PACKAGES:
            if name in self._exit_sends or name not in sys.modules:
                continue
            self._exit_sends.add(name)
            try:
                package, util = sys.modules[name], importlib.import_module(name + ".util")
                in_child = package.parent_process() is not None
            except (ImportError, AttributeError):  # a module of the app's own with that name
                continue
            if in_child:
                _shutdown_at_exit(self, util)
            util.register_after_fork(self, functools.partial(_shutdown_at_exit, util=util))

    def capture(self, distinct_id, event, properties=None, timestamp=None, message_id=None):
        """Queue an event. `timestamp` (datetime, ISO 8601 string or epoch ms) defaults to now.

        `message_id` defaults to a random UUID; pass your own (an order ID, say) to dedupe across your own retries.
        """
        def message():
            if not distinct_id or not event:
                raise VexoError("vexo: capture needs a distinct_id and an event")
            return {
                "type": "capture",
                "distinctId": str(distinct_id),
                "event": str(event),
                "properties": properties or {},
                "timestamp": _timestamp(timestamp),
            }
        self._enqueue(message, message_id)

    def identify(self, distinct_id, traits=None):
        """Queue an identify: merges `traits` into the person with this distinct id."""
        def message():
            if not distinct_id:
                raise VexoError("vexo: identify needs a distinct_id")
            return {"type": "identify", "distinctId": str(distinct_id), "traits": traits or {}}
        self._enqueue(message)

    def flush(self):
        """Send everything queued, blocking until the queue is empty. Send failures go to on_error.

        Called from on_error while that thread is sending, it returns at once, and the send in progress goes on.
        """
        if self._draining_thread == threading.get_ident():
            # on_error called flush() while this thread sends the queue: that send goes on, with its own deadline.
            return
        if self._waits_for_itself():
            self._deferred[threading.get_ident()] = self.flush
            return
        with self._send_lock:
            self._drain()

    def _waits_for_itself(self):
        """Whether a signal handler (SIGTERM's, say) called this on a thread that holds a lock the sender needs: the
        queue's, in capture(), or the abort's, in shutdown(). Waiting for another thread's send would never end.
        capture() makes the call once it lets go of the lock; shutdown() is under way already."""
        return self._lock._is_owned() or self._abort_lock._is_owned()  # RLock's, as threading.Condition uses it

    def shutdown(self):
        """Stop the background thread and send everything queued, giving up after shutdown_timeout seconds.

        What is still queued at the deadline is dropped and reported to on_error. Runs when the process exits
        normally too, including a multiprocessing child process such as a Pool worker that ends without being
        terminated. Before Python 3.13, a child started with fork or forkserver runs its exit send while its other
        threads may still capture, so it sends only what's queued then and doesn't close the client.

        Called from on_error while that thread is sending, it returns at once, and the send in progress goes on, by
        this deadline.
        """
        first = self._deadline is None
        if first:
            self._deadline = time.monotonic() + self.shutdown_timeout
        self._closed = True
        self._wake.set()
        if self._draining_thread == threading.get_ident():
            # on_error called shutdown() while this thread sends the queue: it can't wait for itself, so that send
            # goes on, by this deadline. Past it no request starts, so the abort can only reach one under way, or a
            # retry wait a signal handler's call came in (it began before the deadline existed). The call that set the
            # deadline started the one timer it needs.
            if first:
                self._abort_after(action=self._abort)
            return
        if self._waits_for_itself():
            self._deferred[threading.get_ident()] = self.shutdown
            return
        if self._worker.is_alive() and not self._send_lock._is_owned():
            # When this thread holds the sender's lock (a signal handler's call as flush() begins or ends), the worker
            # isn't sending: it can only be waiting for this thread.
            self._worker.join(self._remaining())
        if not self._send_lock.acquire(timeout=self._remaining()):
            # The worker is still sending at the deadline: end its backoff wait or abort its request, so it reports
            # that batch, then drop what is still queued.
            self._abort()
            # The sender, the worker or an app thread's flush(), reports what its attempt got (SPEC C17, C25).
            if self._send_lock.acquire(timeout=ABORT_GRACE_SECONDS):
                self._send_lock.release()
            # An abort can't end a DNS lookup, or a connect or TLS handshake that began before the deadline: report
            # that batch now, as the process may exit next. Its request can't start after the abort.
            batch = self._take_in_flight()
            if batch is not None:
                error = VexoError(_NOT_SENT)
                error.batch = [message for message, _, _ in batch]
                self._notify(error)
            self._drop_queue()
            return
        try:
            self._drain_by_deadline()
        finally:
            self._send_lock.release()

    def _reset_state(self):
        self._queue = []
        # Reentrant, so that a signal handler's shutdown() as this thread's flush() begins sends the queue itself, and
        # so that a call can tell whether its thread holds one (see _waits_for_itself).
        self._lock = threading.RLock()
        self._send_lock = threading.RLock()
        self._draining_thread = None
        # The socket of the last request, which a forked child must not abort: the parent may still be using it.
        self._socket = None
        self._aborted = None  # the socket _abort_request() shut down, or _PENDING
        self._abort_lock = threading.RLock()  # reentrant so that a call can tell whether its thread holds it
        self._request_deadline = None
        self._in_flight = None  # the batch being sent, reported by whichever of _drain() and shutdown() takes it
        self._wake = threading.Event()
        self._interrupt = threading.Event()
        self._worker = threading.Thread(target=self._run, name="vexo-flush", daemon=True)
        if not self._closed:
            self._worker.start()

    def _send_queue_by_deadline(self):
        """Send what's queued now, giving up after shutdown_timeout seconds like shutdown(), but keep the client open.

        What other threads queue meanwhile is left for the worker. So are the worker's batch and the queue when the
        worker is still sending at the deadline: nothing is aborted or reported then.
        """
        deadline = time.monotonic() + self.shutdown_timeout
        if self._send_lock.acquire(timeout=self._remaining(deadline)):
            try:
                with self._lock:
                    queued = len(self._queue)
                self._drain_by_deadline(deadline, queued)
            finally:
                self._send_lock.release()

    def _enqueue(self, build, message_id=None):
        """Queue the message that build() returns. Never raises: a message that is invalid, or that holds a value
        that can't be converted, is dropped and reported to on_error."""
        if self._closed:
            self._notify(VexoError(SHUT_DOWN))
            return
        try:
            message = build()
            message["messageId"] = str(message_id or uuid.uuid4())
        except VexoError as error:
            self._notify(error)
            return
        except Exception as error:  # noqa: BLE001 -- the caller's values can raise anything; capture() never raises
            self._notify(VexoError("vexo: message dropped, it can't be read or converted: %s" % _reason(error)))
            return
        try:
            # allow_nan=False: the API rejects NaN and Infinity, so such a message is dropped here instead of failing
            # its whole batch with a 400.
            body = json.dumps(message, default=_json_value, separators=(",", ":"), allow_nan=False)
        except Exception as error:  # noqa: BLE001 -- str() of a value, or a value nested too deeply, can raise anything
            self._notify(VexoError("vexo: message dropped, it can't be sent as JSON: %s" % _reason(error)))
            return
        size = len(body.encode("utf-8"))
        if size + BATCH_ENVELOPE_BYTES > MAX_BODY_BYTES:
            self._notify(VexoError("vexo: message dropped, it is larger than 5 MB"))
            return
        with self._lock:
            # shutdown() sets _closed before it sends the queue, which it takes under this lock, so a message that
            # shutdown() overtook while this one was being built is reported here, not left in a queue nothing sends.
            closed = self._closed
            full = len(self._queue) >= self.max_queue_size
            if not closed and not full:
                self._queue.append((message, body, size))
            ready = len(self._queue) >= self.flush_at
        if closed:
            self._notify(VexoError(SHUT_DOWN))
        elif full:
            self._notify(VexoError("vexo: the queue is full; message dropped"))
        elif ready:
            self._wake.set()
        deferred = self._deferred.pop(threading.get_ident(), None)
        if deferred:
            deferred()

    def _run(self):
        # flush_interval 0 turns the timer off: wait until flush_at messages are queued or shutdown() runs.
        interval = self.flush_interval if self.flush_interval > 0 else None
        while not self._closed:
            self._wake.wait(interval)
            self._wake.clear()
            if not self._closed:
                self.flush()

    # Send the queue, or its first `limit` messages, until `deadline` (by default shutdown()'s), then drop the rest.
    def _drain(self, deadline=None, limit=None):
        self._draining_thread = threading.get_ident()
        try:
            while limit is None or limit > 0:
                if self._remaining(deadline) <= 0:
                    self._drop_queue(limit)
                    return
                batch = self._next_batch(limit)
                if not batch:
                    return
                if limit is not None:
                    limit -= len(batch)
                try:
                    self._send(batch, deadline)
                except Exception as error:  # noqa: BLE001 -- every send failure is reported, never raised
                    if self._take_in_flight() is batch:  # shutdown() hasn't reported it
                        error.batch = [message for message, _, _ in batch]
                        self._notify(error)
                else:
                    self._take_in_flight()
        except BaseException:
            # A SystemExit or KeyboardInterrupt (a signal handler's, say) ends the drain: the batch in flight, unless
            # shutdown() reported it, goes back to the head of the queue, for shutdown() or the exit send, which resend
            # it with the same IDs. An exit as it leaves the queue can leave some of it there: that part stays put.
            batch = self._take_in_flight()
            if batch is not None:
                with self._lock:
                    queued = set(map(id, self._queue))
                    self._queue[:0] = [entry for entry in batch if id(entry) not in queued]
            raise
        finally:
            self._draining_thread = None

    def _drain_by_deadline(self, deadline=None, limit=None):
        """_drain() on this thread, and abort its request in flight just after the deadline: `timeout` bounds each
        network operation, so a response that keeps arriving would outlast it. Each operation's timeout is capped at the
        time left when its request started, so a later one can run past the deadline until the abort ends it; a request
        whose operation times out at the deadline reports that timeout first."""
        abort = self._abort_after(deadline)
        try:
            self._drain(deadline, limit)
        finally:
            if abort:
                abort.cancel()
                abort.join()  # an abort already under way ends before the worker can start a request

    def _abort_after(self, deadline=None, action=None):
        """A started timer that aborts the request in flight just after `deadline`, or None if it can't start. `action`
        defaults to _abort_request, which leaves the backoff wait alone."""
        abort = threading.Timer(self._remaining(deadline) + ABORT_GRACE_SECONDS, action or self._abort_request)
        abort.daemon = True
        try:
            abort.start()
        except RuntimeError:  # Python 3.12.0 and 3.12.1 can't start a thread at exit: `timeout` still bounds each step
            return None
        return abort

    # Up to flush_at messages, and up to `limit`, that fit in one request body: taken off the queue, and marked in
    # flight.
    def _next_batch(self, limit=None):
        with self._lock:
            size, count = BATCH_ENVELOPE_BYTES, 0
            available = min(len(self._queue), self.flush_at, self.flush_at if limit is None else limit)
            while count < available \
                    and size + self._queue[count][2] + count <= MAX_BODY_BYTES:
                size += self._queue[count][2]
                count += 1
            batch = self._queue[:count]
            # In flight before it leaves the queue, so that an exit (a signal handler's) between the steps leaves it
            # in both, not in neither.
            with self._abort_lock:
                self._in_flight = batch or None
            del self._queue[:count]
        return batch

    def _drop_queue(self, limit=None):
        with self._lock:
            dropped = self._queue[:limit]
            del self._queue[:limit]
        if dropped:
            error = VexoError("vexo: shutdown deadline reached; %d message(s) dropped" % len(dropped))
            error.batch = [message for message, _, _ in dropped]
            self._notify(error)

    # POST /v1/batch. Network errors, 429 and 5xx are retried with exponential backoff (or the server's Retry-After);
    # messages the server reports as failed are sent again the same way. Dropped messages are reported, not retried.
    # Only a batch that uses up its retries opens the circuit (SPEC C13), not one that the deadline cuts off: an exit
    # send on Python 3.12 and earlier leaves the client open.
    def _send(self, batch, deadline=None):
        # urllib would hand the batch to its ftp or file handler, or fail it as if the network were down (SPEC W3).
        if not _is_http_url(self.host):
            raise VexoError(_BAD_HOST)
        max_retries = 0 if self._circuit_open else self.max_retries
        attempt = 0
        # What the last attempt failed with, if it failed as a whole: reported when the deadline ends the wait (C17).
        last_error = None
        while True:
            if attempt and self._remaining(deadline) <= 0:
                raise last_error or VexoError(_NOT_SENT)
            try:
                result = self._post(batch, deadline)
            except urllib.error.HTTPError as error:
                if 300 <= error.code < 400:
                    error.close()  # its body isn't reported, so a body that stalls mustn't hold the send up
                    location = error.headers.get("Location")
                    detail = "the SDK doesn't follow redirects; check the host setting" + (
                        " (Location: %s)" % location if location else "")
                else:
                    detail = _error_body(error)
                    if self._aborted_this_request():
                        # A body that ends when the connection closes looks complete when the abort closes it.
                        detail = "(body cut off: shutdown deadline reached)"
                retryable = error.code == 429 or error.code >= 500
                rejected = VexoError("vexo: batch rejected with HTTP %d: %s" % (error.code, detail), status=error.code)
                if not retryable or attempt >= max_retries or self._remaining(deadline) <= 0:
                    if retryable and attempt >= max_retries:
                        self._circuit_open = True
                    raise rejected from None
                last_error = rejected
                wait = _retry_after(error)
                self._sleep(_backoff(attempt) if wait is None else wait, deadline)
            except http.client.InvalidURL as error:
                # A host that urlsplit accepts and http.client refuses (a space in its name), or a proxy URL it refuses
                # (from http_proxy, say), isn't a network error (W3).
                raise VexoError("%s or the proxy environment variables (%s)" % (_BAD_HOST, _reason(error))) from error
            except (urllib.error.URLError, OSError, http.client.HTTPException, _UnreadResponse) as error:
                # HTTPException: a reply that isn't valid HTTP (SPEC C7). _UnreadResponse: its lists of dropped and
                # failed messages are lost. The API stores a resent capture once (SPEC A18); a resent identify merges
                # the same traits again.
                if not isinstance(error, _UnreadResponse) and self._aborted_this_request():
                    # The deadline's abort ended it, which would read as the API closing the connection.
                    raise VexoError("vexo: shutdown deadline reached before the API answered") from error
                if attempt >= max_retries or self._remaining(deadline) <= 0:
                    # Retries used up on the API's failures open it (SPEC C13). A last attempt that the deadline cut
                    # off, whether waiting for the headers or reading the body, says nothing about the API.
                    if attempt >= max_retries and self._remaining(deadline) > 0:
                        self._circuit_open = True
                    raise
                last_error = error
                self._sleep(_backoff(attempt), deadline)
            else:
                self._circuit_open = False
                # Read before the batch leaves flight: nothing after that may raise, or it would be neither resent nor
                # reported.
                dropped = _results(result.get("dropped"), batch)
                could_not_store = _results(result.get("failed"), batch)
                failed = [entry for entry, _ in could_not_store if entry is not None]
                resend = failed and attempt < max_retries and self._remaining(deadline) > 0
                with self._abort_lock:
                    if self._in_flight is not batch:
                        return  # shutdown() gave up on this request and reported the batch
                    if resend:
                        # In place, so that a batch that fails later is reported with only the messages the API didn't
                        # confirm. In flight still, while on_error runs for what the API dropped, until the resend is
                        # answered.
                        batch[:] = failed
                    else:
                        # The API answered: shutdown() can't report the batch as not sent while on_error runs.
                        self._in_flight = None
                self._report(dropped, "the server dropped")
                # A failed entry with no index in the batch can't be resent, so it's reported now.
                self._report(could_not_store if not resend else [pair for pair in could_not_store if pair[0] is None],
                             "the server could not store")
                if not resend:
                    return
                last_error = None
                self._sleep(_backoff(attempt), deadline)
            attempt += 1

    def _post(self, batch, deadline=None):
        body = '{"batch":[' + ",".join(json_body for _, json_body, _ in batch) + "]}"
        request = urllib.request.Request(self.host + "/v1/batch", data=body.encode("utf-8"), method="POST", headers={
            "Content-Type": "application/json",
            "X-Api-Key": self.api_key,
            "User-Agent": "vexo-python/" + __version__,
        })
        timeout = max(0.001, min(self.timeout, self._remaining(deadline)))
        # This request has no socket until it connects: an abort mark left on an earlier one doesn't name it.
        self._request_deadline = deadline
        self._track(None)
        with self._opener.open(request, timeout=timeout) as response:
            unread, cause = None, None
            try:
                body = response.read()
            except (OSError, http.client.HTTPException) as error:
                unread, cause = _reason(error), error
            else:
                # An abort at the deadline ends the read, and a body that ends when the connection closes then looks
                # complete (SPEC C25).
                if self._aborted_this_request():
                    unread = "the shutdown deadline cut it off"
            if unread is not None:
                raise _UnreadResponse("vexo: batch sent, but its HTTP %d response couldn't be read: %s"
                                      % (response.status, unread)) from cause
        result = _response_data(body)
        if result is None:
            raise VexoError("vexo: batch sent, but the HTTP %d response isn't the Vexo API's; check the host setting"
                            % response.status, status=response.status)
        return result

    def _report(self, results, what):
        """Report the (entry, reason) pairs from _results()."""
        if results:
            error = VexoError("vexo: %s %d message(s): %s" % (what, len(results), results[0][1]))
            error.dropped = [{"message": entry[0] if entry else None, "reason": reason} for entry, reason in results]
            self._notify(error)

    # Seconds left until `deadline`, by default shutdown()'s.
    def _remaining(self, deadline=None):
        deadline = self._deadline if deadline is None else deadline
        return float("inf") if deadline is None else max(0.0, deadline - time.monotonic())

    def _sleep(self, seconds, deadline=None):
        self._interrupt.wait(min(seconds, self._remaining(deadline)))

    def _notify(self, error):
        """Report `error` to on_error. Every report goes through here (SPEC C21): an on_error that raises is logged
        with its traceback, so it can't end the worker or make capture() raise."""
        try:
            self.on_error(error)
        except Exception:  # noqa: BLE001 -- the caller's callback can raise anything
            log.exception("vexo: on_error raised while reporting: %s", error)  # the report is lost otherwise

    def _take_in_flight(self):
        """The batch being sent, once: the caller reports it."""
        with self._abort_lock:
            batch, self._in_flight = self._in_flight, None
        return batch

    def _request_time_left(self):
        """Seconds the request in flight has left before its deadline: no connection attempt starts past it."""
        return self._remaining(self._request_deadline)

    def _track(self, sock):
        with self._abort_lock:
            if sock is None:
                self._aborted = None
            pending = sock is not None and self._aborted is _PENDING
            self._socket = sock
        if pending:
            self._abort_request()

    def _abort(self):
        """End the worker's backoff wait and abort its request in flight, including the read of its response."""
        self._interrupt.set()
        self._abort_request()

    def _aborted_this_request(self):
        """Whether _abort_request() shut down the socket of the request this thread is sending."""
        return self._aborted is not None and self._aborted is self._socket

    def _abort_request(self):
        """Abort the request in flight, including the read of its response."""
        with self._abort_lock:
            sock = self._socket
            if sock is None or sock.fileno() == -1:
                # It hasn't connected, or TLS has taken its socket over to shake hands: shut down the socket it
                # gets next.
                self._aborted = _PENDING
                return
            self._aborted = sock
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


class _TrackConnections:
    """A urllib handler mixin that passes the socket of each HTTP connection it opens to `track`.

    urllib closes the connection's socket once the response headers arrive (it sends Connection: close), and the
    response goes on reading the body through it, so the socket is what an abort must shut down.
    """

    def __init__(self, track, time_left):
        super().__init__()
        self._track = track
        self._time_left = time_left

    def do_open(self, http_class, request, **kwargs):
        track, time_left = self._track, self._time_left

        def create_and_track(address, timeout, _source_address=None):  # urllib sets no source address
            """socket.create_connection, except that it gives each of the host's addresses only the time left before
            the deadline, not the whole timeout, and tries none past it: on a network that drops connection
            attempts, a host with three addresses took three timeouts (SPEC C12, C17). The socket's timeout, so
            capped, bounds each step after it too."""
            error = socket.timeout("vexo: shutdown deadline reached before connecting")
            for family, kind, proto, _, ip in socket.getaddrinfo(address[0], address[1], 0, socket.SOCK_STREAM):
                left = time_left()
                if left <= 0:
                    break
                sock = None
                try:  # a socket the system can't make (IPv6 on a kernel without it) moves on to the next address
                    sock = socket.socket(family, kind, proto)
                    sock.settimeout(min(timeout, left))
                    sock.connect(ip)
                except OSError as failed:
                    if sock is not None:
                        sock.close()
                    error = failed
                    continue
                track(sock)
                return sock
            raise error

        class Tracked(http_class):
            def connect(self):
                # The raw socket as soon as it connects (an HTTPS proxy's CONNECT runs inside connect()), then the
                # socket TLS wraps it in.
                self._create_connection = create_and_track
                super().connect()
                track(self.sock)

        return super().do_open(Tracked, request, **kwargs)


class _NoRedirects(urllib.request.HTTPRedirectHandler):
    """Reports a redirect instead of following it (SPEC C26): urllib would resend the POST as a GET without its body
    after a 301, 302, or 303, and a 200 to that GET would count as delivered. Declining every 3xx leaves it to the
    default handler, which raises it as an HTTPError without parsing Location: one that doesn't parse is reported
    the same way."""

    def http_error_302(self, request, response, code, message, headers):
        return None

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


class _TrackedHTTPHandler(_TrackConnections, urllib.request.HTTPHandler):
    pass


class _TrackedHTTPSHandler(_TrackConnections, urllib.request.HTTPSHandler):
    pass


_PENDING = object()  # _abort_request() came before the request had a socket it could shut down

_BAD_HOST = ("vexo: batch not sent: host must be an http or https URL without a user name or password; "
             "check the host setting")


def _is_http_url(url):
    """Whether urllib can send to `url` (SPEC W3): an http or https URL with a host name, a port, if any, from 0 to
    65535, and no user name or password, which urllib would take as part of the host name."""
    try:
        parts = urllib.parse.urlsplit(url)
        parts.port  # noqa: B018 -- raises ValueError for a port that isn't a number from 0 to 65535
    except ValueError:
        return False
    return parts.scheme in ("http", "https") and bool(parts.hostname) and "@" not in parts.netloc


def _reason(error):
    """str(error), or its type's name when str() raises, as it can for an exception that holds the caller's value."""
    try:
        return str(error)
    except Exception:  # noqa: BLE001 -- a value's str() can raise anything
        return type(error).__name__


def _shutdown_at_exit(client, util):
    """Send the client's queue when this process exits.

    A multiprocessing finalizer runs when a multiprocessing child process, such as a Pool worker, ends normally, even
    one started with fork or forkserver, which ends with os._exit. A finalizer runs only in the process that
    registered it.

    Priority 100 is above every multiprocessing finalizer (the highest is 15), so it runs before the ones that close a
    Queue or a Manager proxy (10), which on_error may write to.
    """
    util.Finalize(None, _shutdown_and_flush, args=(client,), exitpriority=100)


def _shutdown_and_flush(client):
    # From Python 3.13, a fork or forkserver child flushes stdout and stderr before its exit finalizers run, then
    # calls os._exit, so flush what on_error printed.
    try:
        if threading.main_thread().is_alive():
            # Before Python 3.13, multiprocessing runs this as soon as the child's target returns, before the child's
            # other threads finish, so send only what's queued now and leave the client open: what they capture is
            # sent on the flush interval, as in 0.1.0.
            client._send_queue_by_deadline()
        else:
            client.shutdown()
    finally:
        for stream in (sys.stdout, sys.stderr):
            try:
                stream.flush()
            except Exception:
                pass


def _timestamp(timestamp):
    """Epoch milliseconds as an int; an ISO 8601 string is passed through."""
    if timestamp is None:
        return int(time.time() * 1000)
    if isinstance(timestamp, date):
        return _epoch_ms(timestamp)
    numpy_ms = _numpy_epoch_ms(timestamp)
    if numpy_ms is not None:
        return numpy_ms
    # numbers.Real includes NumPy's numbers, and its timedelta64, which isn't a time; a Decimal isn't one. int() raises
    # for NaN or infinity.
    if isinstance(timestamp, (numbers.Real, Decimal)) and not isinstance(timestamp, bool) \
            and not _is_numpy(timestamp, "timedelta64"):
        return int(timestamp)
    return timestamp


def _epoch_ms(value):
    """Epoch milliseconds of a date or datetime, in integer arithmetic: a float timestamp can be 1 ms early. Uses only
    datetime's own methods, because a subclass (pendulum's, for one) can subtract to a type of its own."""
    if not isinstance(value, datetime):
        value = datetime(value.year, value.month, value.day)
    value = _utc(_a_time(value))
    return calendar.timegm(value.utctimetuple()) * 1000 + value.microsecond // 1000


def _is_numpy(value, name=None):
    """Whether value is a NumPy scalar or array (of the type `name`, if given), without importing NumPy."""
    return type(value).__module__ == "numpy" and name in (None, type(value).__name__)


def _numpy_epoch_ms(value):
    """Epoch milliseconds of a NumPy datetime64, or None for any other value."""
    if not _is_numpy(value, "datetime64"):
        return None
    return int(_a_time(value).astype("datetime64[ms]").astype("int64"))


def _a_time(value):
    """value, unless it's pandas or NumPy NaT, which, like a float NaN, isn't equal to itself."""
    if value != value:
        raise ValueError("NaT can't be sent as a time")
    return value


def _iso(value):
    """A datetime as "2026-11-07T12:00:00.000Z"."""
    return _utc(_a_time(value)).replace(tzinfo=None).isoformat(timespec="milliseconds") + "Z"


def _utc(value):
    """A datetime in UTC; a naive one is read as UTC (SPEC.md M5)."""
    return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _json_value(value):
    """The JSON form of a value json.dumps can't encode, the same in every Vexo SDK (SPEC.md M11).

    A datetime or a NumPy datetime64 becomes "2026-11-07T12:00:00.000Z" (a datetime64 in days, weeks, months or years
    "2026-11-07", like a date), a NumPy bool or number the Python bool or number it holds (a float32 with its own
    shortest digits, 0.1 rather than 0.10000000149011612), a Decimal plain decimal notation with all its digits, and
    anything else (a date, a UUID) str(value). NaT raises ValueError.
    """
    if isinstance(value, datetime):
        return _iso(value)
    kind = getattr(getattr(value, "dtype", None), "kind", None) if _is_numpy(value) else None
    if kind in ("b", "i", "u", "f") and getattr(value, "shape", None) == ():
        return float(str(value)) if kind == "f" else value.item()
    numpy_ms = _numpy_epoch_ms(value)
    if numpy_ms is not None:
        if value.dtype.name.rstrip("]")[-1] in "DWMY":  # datetime64[D], [2D], [W], [6M], [Y]: the unit's letter
            return str(value.astype("datetime64[D]"))
        return _iso(EPOCH + timedelta(milliseconds=numpy_ms))
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("%s can't be sent as a JSON number" % value)
        return format(value, "f")
    return str(value)


def _error_body(error):
    """The body of an HTTP error response, or why it's cut off: a read that fails leaves the status to decide."""
    try:
        with error:
            return error.read().decode("utf-8", "replace")
    except (OSError, http.client.HTTPException) as read_error:
        return "(body cut off: %s)" % _reason(read_error)


def _response_data(body):
    """The envelope's data, or None for a body that isn't the API's. The API's every answer is a JSON object with a
    success key. Any other body (a proxy's or a web server's page, say) came from something else, which may have passed
    the batch on: it's reported, not retried, and the circuit is left as it is (SPEC C27). An empty body (a 204, say)
    counts as delivered, and a data that isn't an object as nothing dropped or failed (SPEC W6)."""
    if not body:
        return {}
    try:
        envelope = json.loads(body.decode("utf-8"))
    except ValueError:  # not UTF-8, or not JSON
        return None
    if not isinstance(envelope, dict) or "success" not in envelope:
        return None
    data = envelope.get("data")
    return data if isinstance(data, dict) else {}


def _results(results, batch):
    """The API's dropped or failed list as (entry, reason) pairs; the entry is None for an index that isn't one of the
    batch's. An entry that isn't an object, or that lacks either key, is read as far as it goes."""
    pairs = []
    for result in results if isinstance(results, list) else []:
        result = result if isinstance(result, dict) else {}
        index = result.get("index")
        in_batch = type(index) is int and 0 <= index < len(batch)
        pairs.append((batch[index] if in_batch else None, result.get("reason")))
    return pairs


def _backoff(attempt):
    base = min(2.0 ** attempt, MAX_BACKOFF_SECONDS)
    return base / 2 + random.random() * base / 2


def _retry_after(error):
    try:
        return min(float(error.headers.get("Retry-After")), 60.0)
    except (TypeError, ValueError):
        return None
