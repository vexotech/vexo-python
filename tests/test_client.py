from tests import loopback_only  # first: no test may connect beyond this machine
import errno
import http.client
import importlib.util
import json
import multiprocessing
import os
import queue
import socket
import ssl
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import unittest
import warnings
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

from vexo import Vexo, VexoError

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# A child process's PYTHONPATH: the package, and the site file that loads the loopback-only guard.
CHILD_PATH = os.pathsep.join([ROOT, os.path.join(ROOT, "tests", "child_site")])
# Optional packages that some tests use; CI installs them.
HAS_NUMPY = importlib.util.find_spec("numpy") is not None
HAS_PANDAS = importlib.util.find_spec("pandas") is not None
HAS_MULTIPROCESS = importlib.util.find_spec("multiprocess") is not None
# FakeApi payloads: send the headers and part of the body, then close the connection, or stall for 2 seconds (with no
# Content-Length: the body ends when the connection closes), or send one more byte every 0.2 seconds, never finishing;
# or answer with a line that isn't HTTP.
BREAK_OFF = object()
STALL = object()
STALL_UNFRAMED = object()
DRIP = object()
LATE = object()  # the headers and part of the body, then the rest 0.6 s later
LATE_FAILED = object()  # LATE, with the batch's first message listed in failed
NOT_HTTP = object()
# The client a Pool task uses: inherited through fork, or created in the child by _create_pool_client.
_pool_client = None


def _create_pool_client(host):
    global _pool_client
    _pool_client = Vexo("test-key", host=host, flush_interval=60)


def _capture_in_pool(event):
    _pool_client.capture("pool", event)


# The multiprocessing queue a Pool task writes to and _pool_client's on_error reports to, as a QueueHandler does.
_pool_reports = None


def _report_and_capture_in_pool(event):
    _pool_reports.put("task ran")
    _pool_client.capture("pool", event)


def _capture_from_a_thread_that_outlives_the_target():
    def capture_later():
        time.sleep(0.2)
        _pool_client.capture("thread", "late")
        time.sleep(1)

    threading.Thread(target=capture_later).start()


def _capture_and_let_the_worker_start(event):
    _pool_client.capture("pool", event)
    time.sleep(0.2)


def _capture_from_a_busy_thread():
    def capture_often():
        for i in range(100):
            _pool_client.capture("thread", "busy%d" % i)
            time.sleep(0.005)
        _pool_client.flush()

    threading.Thread(target=capture_often).start()


def _capture_while_the_exit_send_runs():
    _pool_client.capture("target", "first")

    def capture_during():
        time.sleep(0.1)
        _pool_client.capture("thread", "during")
        _pool_client.flush()

    threading.Thread(target=capture_during).start()


def _capture_after_the_target_returns(host):
    vexo = Vexo("test-key", host=host, flush_interval=60)

    def capture_later():
        time.sleep(0.2)
        vexo.capture("thread", "after_the_target")

    threading.Thread(target=capture_later).start()


class FakeApi:
    """A local API that records each batch request and answers with the next scripted response."""

    def __init__(self, responses=None, delay=0, tls=None):
        self.requests = []
        self.gets = 0  # a client that follows a redirect resends the POST as a GET
        self.delay = delay
        self.responses = list(responses or [])
        api = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                api.requests.append({"path": self.path, "headers": dict(self.headers), "body": body})
                status, headers, payload = api.responses.pop(0) if api.responses else (200, {}, None)
                time.sleep(api.delay)
                if payload is NOT_HTTP:
                    self.wfile.write(b"garbage\r\n\r\n")
                    self.close_connection = True
                    return
                if payload in (BREAK_OFF, STALL, STALL_UNFRAMED, DRIP):
                    self.send_response(status)
                    if payload is not STALL_UNFRAMED:
                        self.send_header("Content-Length", "100")
                    for name, value in headers.items():
                        self.send_header(name, value)
                    self.end_headers()
                    self.wfile.write(b'{"success":')
                    self.wfile.flush()
                    if payload in (STALL, STALL_UNFRAMED):
                        time.sleep(2)
                    for _ in range(80 if payload is DRIP else 0):
                        time.sleep(0.2)
                        try:
                            self.wfile.write(b" ")
                            self.wfile.flush()
                        except OSError:  # the client gave up
                            break
                    self.close_connection = True
                    return
                late = payload is LATE or payload is LATE_FAILED
                if payload is None or late:
                    failed = [{"index": 0, "reason": "retry"}] if payload is LATE_FAILED else []
                    payload = {"success": True, "code": 200, "data": {
                        "accepted": len(body["batch"]) - len(failed), "dropped": [], "failed": failed}}
                data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                for name, value in headers.items():
                    self.send_header(name, value)
                self.end_headers()
                if late:
                    self.wfile.write(data[:10])
                    self.wfile.flush()
                    time.sleep(0.6)
                    data = data[10:]
                self.wfile.write(data)

            def do_GET(self):
                # Answer as if the GET delivered the batch, as a server that a redirect points at might.
                api.gets += 1
                data = json.dumps({"success": True, "code": 200, "data": {"accepted": 1, "dropped": []}}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        if tls:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(*tls)
            self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.host = "%s://127.0.0.1:%d" % ("https" if tls else "http", self.server.server_address[1])

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def _self_signed_cert(directory):
    """(certificate, key) files for a test TLS server, made with the openssl command; None without it."""
    cert, key = os.path.join(directory, "cert.pem"), os.path.join(directory, "key.pem")
    try:
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
                        "-days", "1", "-subj", "/CN=127.0.0.1"], check=True, capture_output=True)
    except (OSError, subprocess.CalledProcessError):
        return None
    return cert, key


class VexoTest(unittest.TestCase):
    def client(self, responses=None, delay=0, **options):
        self.api = FakeApi(responses, delay)
        self.addCleanup(self.api.close)
        self.errors = []
        options.setdefault("flush_interval", 60)
        vexo = Vexo("test-key", host=self.api.host, on_error=self.errors.append, **options)
        self.addCleanup(vexo.shutdown)
        return vexo

    def test_sends_queued_messages_as_one_batch_with_the_api_key(self):
        vexo = self.client()
        vexo.identify("user_1", {"plan": "pro"})
        vexo.capture("user_1", "purchase", {"amount": 42}, timestamp=datetime(2026, 11, 7, 12, 0, 0))
        vexo.shutdown()

        self.assertEqual(len(self.api.requests), 1)
        request = self.api.requests[0]
        self.assertEqual(request["path"], "/v1/batch")
        self.assertEqual(request["headers"]["X-Api-Key"], "test-key")
        self.assertTrue(request["headers"]["User-Agent"].startswith("vexo-python/"))
        identify, capture = request["body"]["batch"]
        self.assertEqual((identify["type"], identify["distinctId"], identify["traits"]), ("identify", "user_1", {"plan": "pro"}))
        self.assertEqual((capture["type"], capture["event"], capture["properties"]), ("capture", "purchase", {"amount": 42}))
        self.assertEqual(capture["timestamp"], 1794052800000)
        self.assertNotEqual(identify["messageId"], capture["messageId"])
        self.assertEqual(self.errors, [])

    def test_defaults_the_timestamp_to_now_in_integer_milliseconds(self):
        vexo = self.client()
        before = int(time.time() * 1000)
        vexo.capture("u", "a")
        vexo.capture("u", "b", timestamp=time.time() * 1000)
        vexo.flush()
        first, second = (m["timestamp"] for m in self.api.requests[0]["body"]["batch"])
        self.assertIsInstance(first, int)
        self.assertIsInstance(second, int)
        self.assertGreaterEqual(first, before)

    def test_sends_the_callers_message_id_unchanged(self):
        vexo = self.client()
        vexo.capture("u", "a", message_id="order-1234-paid")
        vexo.capture("u", "b")
        vexo.flush()
        own, generated = (m["messageId"] for m in self.api.requests[0]["body"]["batch"])
        self.assertEqual(own, "order-1234-paid")
        self.assertEqual(len(generated), 36)

    def test_the_loopback_only_guard_refuses_a_connection_to_a_vexo_host_before_it_is_made(self):
        # The canary. The guard refuses the default host, checked directly: no test sends to it, so a guard that stops
        # covering a way to connect can't make this test the one that reaches production. Each way a test can connect
        # is tried with a name that can never resolve (.invalid, RFC 2606) and refused with the guard's message, in this
        # process and in a child; the attempts here are taken so that they don't fail the run.
        with self.assertRaisesRegex(OSError, "loopback-only guard: a test tried to connect to api.vexo.co; "):
            loopback_only.check("api.vexo.co")
        host = "vexo-guard-canary.invalid"
        message = "loopback-only guard: a test tried to connect to %s; " % host
        self.errors = []
        vexo = Vexo("test-key", host="https://" + host, flush_interval=60, max_retries=0,
                    on_error=self.errors.append)
        self.addCleanup(vexo.shutdown)
        vexo.capture("u", "a")
        vexo.flush()
        self.assertEqual(len(self.errors), 1)
        self.assertIn(message, str(self.errors[0]))
        for connect in (lambda: socket.getaddrinfo(host, 443),
                        lambda: socket.create_connection((host, 443), timeout=1),
                        lambda: socket.socket().connect((host, 443)),
                        lambda: socket.socket().connect_ex((host, 443))):
            with self.assertRaisesRegex(OSError, message):
                connect()
        # Through a proxy on this machine (a closed port here), the host the request is for is refused before the
        # proxy is asked for it: by CONNECT for https, by an absolute URL for http.
        for scheme in ("https", "http"):
            with mock.patch.dict(os.environ, {scheme + "_proxy": "http://127.0.0.1:9"}):
                os.environ.pop("no_proxy", None)
                os.environ.pop("NO_PROXY", None)
                self.errors = []
                vexo = Vexo("test-key", host=scheme + "://" + host, flush_interval=60, max_retries=0,
                            on_error=self.errors.append)
                self.addCleanup(vexo.shutdown)
                vexo.capture("u", "a")
                vexo.flush()
                self.assertEqual(len(self.errors), 1, scheme)
                self.assertIn(message, str(self.errors[0]), scheme)
        self.assertEqual(len(loopback_only.take_refused()), 8)

        # A child the guard refuses fails, even when it catches the error.
        script = "import socket\ntry:\n    socket.getaddrinfo(%r, 443)\nexcept OSError:\n    pass\n" % host
        child = subprocess.run([sys.executable, "-c", script], env=dict(os.environ, PYTHONPATH=CHILD_PATH),
                               capture_output=True, text=True, timeout=30)
        self.assertEqual(child.returncode, 1, child.stderr)
        self.assertIn(message, child.stderr)

    def test_reports_a_2xx_whose_body_is_not_the_apis_once_without_changing_the_circuit(self):
        # A proxy's or a web server's page may have passed the batch on: it's reported, not retried, and the circuit is
        # left as it is (SPEC C27). The API's every answer is a JSON object with a success key.
        message = "vexo: batch sent, but the HTTP 200 response isn't the Vexo API's; check the host setting"
        for body in (b"<html>ok</html>", b"[]", b"null", b'{"data":{}}', b"\xff"):
            with self.subTest(body):
                retry = (500, {"Retry-After": "0"}, None)
                page = (200, {}, body)
                vexo = self.client([page, retry, retry, page, retry, (204, {}, b""), retry, retry], max_retries=1)
                for event in ("page", "next", "again", "last", "empty", "after"):
                    vexo.capture("u", event)
                    vexo.flush()

                # The page isn't retried. It doesn't open the circuit: "next" still gets its retry, and uses it up. Nor
                # does it close the circuit "next" opened: "last" gets a single attempt. A 204 counts as delivered and
                # closes the circuit: "after" gets its retry again.
                self.assertEqual(self.batches(),
                                 [["page"], ["next"], ["next"], ["again"], ["last"], ["empty"], ["after"], ["after"]])
                self.assertEqual([getattr(error, "status", None) for error in self.errors], [200, 500, 200, 500, 500])
                for error, event in ((self.errors[0], "page"), (self.errors[2], "again")):
                    self.assertEqual(str(error), message)
                    self.assertEqual([m["event"] for m in error.batch], [event])

    def test_counts_an_envelope_whose_data_is_not_an_object_as_delivered(self):
        # SPEC W6: nothing dropped or failed.
        vexo = self.client([(200, {}, b'{"success":true,"data":"OK"}')])
        vexo.capture("u", "a")
        vexo.flush()
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual(self.errors, [])

    def test_reads_dropped_and_failed_entries_it_cannot_use_without_losing_the_batch(self):
        # An entry without a reason, or without an index in the batch, made the report raise after the batch had left
        # flight: it was neither resent nor reported. A negative index named a message from the end of the batch. A
        # failed entry with no index in the batch can't be resent: it's reported at once.
        data = {"accepted": 0, "dropped": [{"index": 0}, "junk", {"index": "1", "reason": "r"}],
                "failed": [{"index": 1, "reason": "retry"}, {"reason": "no index"},
                           {"index": -2, "reason": "negative"}]}
        vexo = self.client([(200, {}, {"success": True, "code": 200, "data": data})], flush_at=2)
        vexo.capture("u", "a")
        vexo.capture("u", "b")
        vexo.flush()

        self.assertEqual(self.batches(), [["a", "b"], ["b"]])
        reports = [[(d["message"] and d["message"]["event"], d["reason"]) for d in e.dropped] for e in self.errors]
        self.assertEqual(reports, [[("a", None), (None, None), (None, "r")], [(None, "no index"), (None, "negative")]])
        self.assertEqual([str(e) for e in self.errors][1:], ["vexo: the server could not store 2 message(s): no index"])

    def test_reports_a_batch_once_when_the_api_answers_after_shutdown_gave_up_on_it(self):
        # shutdown() reported the batch as not sent; the API's answer that comes later adds no second report.
        posting = threading.Event()
        answer = threading.Event()

        def post(batch, deadline=None):
            posting.set()
            answer.wait(5)
            return {"accepted": 0, "dropped": [{"index": 0, "reason": "too big"}]}

        vexo = self.client(flush_interval=60, shutdown_timeout=0.3)
        with mock.patch.object(vexo, "_post", side_effect=post):
            vexo.capture("u", "a")
            sender = threading.Thread(target=vexo.flush)
            sender.start()
            self.assertTrue(posting.wait(5))
            vexo.shutdown()
            answer.set()
            sender.join(5)

        self.assertEqual([(str(e), [m["event"] for m in getattr(e, "batch", None) or []]) for e in self.errors],
                         [("vexo: shutdown deadline reached before the batch was sent", ["a"])])

    def test_keeps_failed_messages_in_flight_while_on_error_handles_what_the_api_dropped(self):
        # A slow on_error (a call to an error tracker, say) runs past the shutdown deadline: shutdown() reports the
        # failed message it was to resend, as the process may exit next.
        data = {"accepted": 0, "dropped": [{"index": 0, "reason": "too big"}],
                "failed": [{"index": 1, "reason": "retry"}]}
        reporting = threading.Event()
        errors = []

        def on_error(error):
            errors.append(error)
            reporting.set()
            time.sleep(1.5)

        api = FakeApi([(200, {}, {"success": True, "code": 200, "data": data})])
        self.addCleanup(api.close)
        vexo = Vexo("test-key", host=api.host, flush_at=2, flush_interval=60, shutdown_timeout=0.3, on_error=on_error)
        vexo.capture("u", "dropped")
        vexo.capture("u", "failed")
        self.assertTrue(reporting.wait(5))
        vexo.shutdown()

        self.assertEqual([(str(e), [m["event"] for m in getattr(e, "batch", None) or []]) for e in errors],
                         [("vexo: the server dropped 1 message(s): too big", []),
                          ("vexo: shutdown deadline reached before the batch was sent", ["failed"])])
        vexo._worker.join(3)

    def test_reports_what_an_app_threads_send_got_when_the_shutdown_deadline_ends_it(self):
        # shutdown() waits for the sender, the worker or an app thread's flush(), to report its own attempt (SPEC C17,
        # C25), not only for the worker.
        cases = (("503 in its backoff wait", (503, {"Retry-After": "30"}, {"success": False}), 503,
                  "vexo: batch rejected with HTTP 503: "),
                 ("200 whose body stalls", (200, {}, STALL), None,
                  "vexo: batch sent, but its HTTP 200 response couldn't be read: "))
        for name, response, status, prefix in cases:
            with self.subTest(name):
                vexo = self.client([response], timeout=30, shutdown_timeout=0.5)
                vexo.capture("u", "a")
                sender = threading.Thread(target=vexo.flush)
                sender.start()
                while not self.api.requests:
                    time.sleep(0.01)
                time.sleep(0.1)
                vexo.shutdown()
                sender.join(5)

                self.assertEqual(len(self.errors), 1, self.errors)
                self.assertEqual(getattr(self.errors[0], "status", None), status)
                self.assertTrue(str(self.errors[0]).startswith(prefix), str(self.errors[0]))
                self.assertEqual([m["event"] for m in self.errors[0].batch], ["a"])

    def test_names_the_proxy_settings_when_http_client_refuses_a_proxy_url(self):
        # The host is fine; an http_proxy with a port that isn't a number is what http.client refuses.
        self.errors = []
        # Set until the request is made: urllib decides then whether to bypass the proxy.
        with mock.patch.dict(os.environ, {"http_proxy": "http://127.0.0.1:abc"}):
            os.environ.pop("no_proxy", None)
            os.environ.pop("NO_PROXY", None)
            vexo = Vexo("test-key", host="http://127.0.0.1:9", flush_interval=60, max_retries=1,
                        on_error=self.errors.append)
            self.addCleanup(vexo.shutdown)
            vexo.capture("u", "a")
            vexo.flush()
        self.assertEqual([str(e) for e in self.errors], [
            "vexo: batch not sent: host must be an http or https URL without a user name or password; check the host "
            "setting or the proxy environment variables (nonnumeric port: 'abc')"])

    def test_strips_whitespace_and_trailing_slashes_around_the_host_in_any_mix(self):
        # As a .env file can leave it. A space left at the end would otherwise land in the path.
        api = FakeApi()
        self.addCleanup(api.close)
        self.errors = []
        for host in [" %s/ \n" % api.host, "%s /" % api.host, "%s/\r/" % api.host]:
            vexo = Vexo("test-key", host=host, flush_interval=60, on_error=self.errors.append)
            vexo.capture("u", "e")
            vexo.shutdown()
        self.assertEqual([r["path"] for r in api.requests], ["/v1/batch", "/v1/batch", "/v1/batch"])
        self.assertEqual(self.errors, [])

    def test_takes_an_unset_empty_or_blank_host_as_the_default_host(self):
        # An unset VEXO_HOST, or a VEXO_HOST= line in a .env file, say.
        for host in [None, "", " \n"]:
            vexo = Vexo("test-key", host=host, flush_interval=60)
            self.addCleanup(vexo.shutdown)
            self.assertEqual(vexo.host, "https://api.vexo.co", repr(host))

    def test_strips_whitespace_around_the_api_key(self):
        api = FakeApi()
        self.addCleanup(api.close)
        self.errors = []
        vexo = Vexo(" test-key\r\n", host=api.host, flush_interval=60, on_error=self.errors.append)  # a CRLF key file
        self.addCleanup(vexo.shutdown)
        vexo.capture("u", "e")
        vexo.flush()
        self.assertEqual([r["headers"]["X-Api-Key"] for r in api.requests], ["test-key"])
        self.assertEqual(self.errors, [])
        # A key of only whitespace is accepted, as on main, and the API's rejection of each batch is reported.
        rejecting = FakeApi([(401, {}, b'{"success":false,"code":401}')])
        self.addCleanup(rejecting.close)
        vexo = Vexo(" \n", host=rejecting.host, flush_interval=60, on_error=self.errors.append)
        self.addCleanup(vexo.shutdown)
        vexo.capture("u", "e")
        vexo.flush()
        self.assertEqual([r["headers"]["X-Api-Key"] for r in rejecting.requests], [""])
        self.assertEqual([getattr(e, "status", None) for e in self.errors], [401])
        with self.assertRaises(ValueError):
            Vexo("")

    def test_sends_a_datetime_at_its_exact_millisecond(self):
        # 1096707882.534 * 1000 is 1096707882533.9999 as a float.
        vexo = self.client()
        vexo.capture("u", "e", timestamp=datetime(2004, 10, 2, 9, 4, 42, 534000, tzinfo=timezone.utc))
        # The digits below the millisecond are dropped, toward the past, as in the ISO form (M11).
        vexo.capture("u", "e", timestamp=datetime(2026, 11, 7, 12, 0, 0, 999500, tzinfo=timezone.utc))
        vexo.capture("u", "e", timestamp=datetime(1969, 12, 31, 23, 59, 59, 999500, tzinfo=timezone.utc))
        vexo.capture("u", "e", timestamp=date(2026, 11, 7))  # midnight UTC
        vexo.flush()
        self.assertEqual([m["timestamp"] for m in self.api.requests[0]["body"]["batch"]],
                         [1096707882534, 1794052800999, -1, 1794009600000])

    def test_sends_a_datetime_subclass_that_subtracts_to_a_type_of_its_own(self):
        class OwnArithmetic(datetime):
            # Like pendulum's DateTime, whose difference is an Interval that a timedelta can't divide.
            def __sub__(self, other):
                return object()

        vexo = self.client()
        vexo.capture("u", "e", timestamp=OwnArithmetic(2026, 11, 7, 12, 0, 0, 123000, tzinfo=timezone.utc))
        vexo.flush()
        self.assertEqual([m["timestamp"] for m in self.api.requests[0]["body"]["batch"]], [1794052800123])
        self.assertEqual(self.errors, [])

    @unittest.skipUnless(HAS_NUMPY, "needs numpy")
    def test_sends_numpy_times_as_times(self):
        import numpy as np
        vexo = self.client()
        vexo.capture("u", "datetime64", {"at": np.datetime64("2026-11-07T12:00:00.123456"), "day": np.datetime64("2026-11-07"),
                                         "week": np.datetime64("2026-11-07", "W"), "month": np.datetime64("2026-11"),
                                         "year": np.datetime64("2026"), "two_days": np.datetime64("2026-11-07", "2D"),
                                         "masked": np.ma.masked},
                     timestamp=np.datetime64("2026-11-07T12:00:00.123"))
        vexo.capture("u", "int64", timestamp=np.int64(1794052800123))
        vexo.capture("u", "decimal", timestamp=Decimal("1794052800123"))
        # A timedelta64 is a NumPy integer but not a time: it's sent as its string form, which the API rejects.
        vexo.capture("u", "timedelta64", timestamp=np.timedelta64(1794052800123, "ms"))
        vexo.flush()
        batch = self.api.requests[0]["body"]["batch"]
        self.assertEqual([m["timestamp"] for m in batch], [1794052800123] * 3 + ["1794052800123 milliseconds"])
        self.assertEqual(batch[0]["properties"], {"at": "2026-11-07T12:00:00.123Z", "day": "2026-11-07", "week": "2026-11-05",
                                                  "month": "2026-11-01", "year": "2026-01-01", "two_days": "2026-11-07",
                                                  "masked": "--"})
        self.assertEqual(self.errors, [])

    @unittest.skipUnless(HAS_NUMPY, "needs numpy")
    def test_sends_numpy_bools_and_numbers_as_json_bools_and_numbers(self):
        # As pandas hands them out, from a row or a column's sum (SPEC M11).
        import numpy as np
        vexo = self.client()
        vexo.capture("u", "scalars", {"count": np.int64(5), "size": np.uint8(255), "ratio": np.float32(0.1),
                                      "big": np.float64(1e300), "flag": np.bool_(True), "array": np.array([1, 2])})
        vexo.capture("u", "nan", {"ratio": np.float32("nan")})
        vexo.flush()
        batch = self.api.requests[0]["body"]["batch"]
        # A float32 keeps its own shortest digits, 0.1, not those of the nearest double, 0.10000000149011612.
        self.assertEqual([m["properties"] for m in batch],
                         [{"count": 5, "size": 255, "ratio": 0.1, "big": 1e300, "flag": True, "array": "[1 2]"}])
        # NaN is dropped and reported, as a float's is.
        self.assertEqual(len(self.errors), 1)
        self.assertIn("can't be sent as JSON", str(self.errors[0]))

    @unittest.skipUnless(HAS_NUMPY and HAS_PANDAS, "needs numpy and pandas")
    def test_drops_a_message_with_a_not_a_time_value(self):
        import numpy as np
        import pandas as pd
        vexo = self.client()
        vexo.capture("u", "pandas_nat_property", {"at": pd.NaT})
        vexo.identify("u", {"at": np.datetime64("NaT")})
        vexo.capture("u", "pandas_nat_timestamp", timestamp=pd.NaT)
        vexo.capture("u", "numpy_nat_timestamp", timestamp=np.datetime64("NaT"))
        vexo.capture("u", "ok", timestamp=pd.Timestamp("2026-11-07T12:00:00.123456789"))
        vexo.flush()
        batch = self.api.requests[0]["body"]["batch"]
        self.assertEqual([(m.get("event"), m["timestamp"]) for m in batch], [("ok", 1794052800123)])
        self.assertEqual(len(self.errors), 4)
        self.assertTrue(all(isinstance(e, VexoError) and "NaT can't be sent as a time" in str(e) for e in self.errors),
                        self.errors)

    def test_sends_a_batch_again_when_a_2xx_body_breaks_off(self):
        vexo = self.client([(200, {}, BREAK_OFF)])
        vexo.capture("u", "e")
        vexo.flush()
        self.assertEqual(len(self.api.requests), 2)
        self.assertEqual(self.api.requests[1]["body"]["batch"][0]["messageId"],
                         self.api.requests[0]["body"]["batch"][0]["messageId"])
        self.assertEqual(self.errors, [])

    def test_reports_a_2xx_whose_body_cant_be_read_as_sent(self):
        for body, options, cause in [(BREAK_OFF, {}, http.client.IncompleteRead), (STALL, {"timeout": 1}, OSError)]:
            with self.subTest(cause=cause.__name__):
                vexo = self.client([(200, {}, body)], max_retries=0, **options)
                vexo.capture("u", "e")
                vexo.flush()
                self.assertEqual(len(self.api.requests), 1)
                self.assertEqual(len(self.errors), 1)
                error = self.errors[0]
                self.assertIsInstance(error, VexoError)
                self.assertIsNone(error.status)
                self.assertTrue(str(error).startswith("vexo: batch sent, but its HTTP 200 response couldn't be read: "), error)
                self.assertIsInstance(error.__cause__, cause)
                self.assertEqual(len(error.batch), 1)

    def test_retries_a_5xx_whose_error_body_times_out(self):
        # A timeout well above the time the status line takes on a loaded machine, and below STALL's 2 seconds.
        vexo = self.client([(503, {"Retry-After": "0"}, STALL)], timeout=1)
        vexo.capture("u", "e")
        vexo.flush()
        self.assertEqual(len(self.api.requests), 2)
        self.assertEqual(self.errors, [])

    def test_reports_a_4xx_whose_error_body_breaks_off_with_its_status(self):
        vexo = self.client([(400, {}, BREAK_OFF)])
        vexo.capture("u", "e")
        vexo.flush()
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual([(type(e), getattr(e, "status", None)) for e in self.errors], [(VexoError, 400)])
        self.assertIn("body cut off", str(self.errors[0]))

    def test_an_on_error_that_calls_flush_does_not_deadlock(self):
        vexo = self.client([(400, {}, None)], shutdown_timeout=1, flush_at=1)
        sent_when_flush_returned = []

        def on_error(error):
            self.errors.append(error)
            # Only the 400 flushes: a regression then fails the join below instead of hanging the cleanup's report.
            if getattr(error, "status", None) == 400:
                vexo.flush()
                sent_when_flush_returned.append(len(self.api.requests))

        vexo.on_error = on_error
        vexo.capture("u", "rejected")
        vexo.capture("u", "next")
        flusher = threading.Thread(target=vexo.flush, daemon=True)
        flusher.start()
        flusher.join(5)
        self.assertFalse(flusher.is_alive(), "flush() deadlocked in on_error")
        self.assertEqual([getattr(e, "status", None) for e in self.errors], [400])
        # flush() returned at once, without sending the next batch itself.
        self.assertEqual(sent_when_flush_returned, [1])
        # The send that on_error interrupted went on with the next batch.
        self.assertEqual([r["body"]["batch"][0]["event"] for r in self.api.requests], ["rejected", "next"])

    def test_does_not_follow_a_redirect_and_reports_it_without_changing_the_circuit(self):
        message = "vexo: batch rejected with HTTP %d: the SDK doesn't follow redirects; check the host setting"
        at = {"Location": "/v1/batch"}
        unparseable = {"Location": "http://[::1"}
        # urllib follows a 301, 302 or 303 as a GET, and parses Location before it decides; each code has its own
        # handler method.
        cases = tuple((str(status), status, at, None, message + " (Location: /v1/batch)")
                      for status in (301, 302, 303, 307, 308)) + tuple(
            ("%d whose Location doesn't parse" % status, status, unparseable, None, message + " (Location: http://[::1)")
            for status in (301, 307, 308)) + (
            ("302 without a Location", 302, {}, None, message),
            ("307 whose body breaks off", 307, at, BREAK_OFF, message + " (Location: /v1/batch)"))
        for name, status, headers, payload, want in cases:
            with self.subTest(name):
                retry = (500, {"Retry-After": "0"}, None)
                vexo = self.client([(status, headers, payload), retry, retry, (status, headers, payload), retry],
                                   max_retries=1)
                for event in ("moved", "next", "again", "last"):
                    vexo.capture("u", event)
                    vexo.flush()

                # Each redirect is reported, not followed or retried. It doesn't open the circuit: "next" still gets
                # its retry, and uses it up. Nor does it close the circuit "next" opened: "last" gets a single attempt.
                self.assertEqual(self.batches(), [["moved"], ["next"], ["next"], ["again"], ["last"]])
                self.assertEqual(self.api.gets, 0)
                self.assertEqual([getattr(error, "status", None) for error in self.errors], [status, 500, status, 500])
                for error, event in ((self.errors[0], "moved"), (self.errors[2], "again")):
                    self.assertEqual(str(error), want % status)
                    self.assertEqual([m["event"] for m in error.batch], [event])

    def test_retries_a_reply_that_is_not_http(self):
        vexo = self.client([(200, {}, NOT_HTTP)])
        vexo.capture("u", "e")
        vexo.flush()
        self.assertEqual(len(self.api.requests), 2)
        self.assertEqual(self.errors, [])

    def test_an_app_module_named_multiprocess_does_not_stop_the_client(self):
        # A module of its own (no .util), and a package of its own with a .util but no parent_process.
        package = type(sys)("multiprocess")
        package.__path__ = []
        for modules in ({"multiprocess": type(sys)("multiprocess")},
                        {"multiprocess": package, "multiprocess.util": type(sys)("multiprocess.util")}):
            with self.subTest(sorted(modules)):
                with mock.patch.dict(sys.modules, modules):
                    vexo = self.client()
                vexo.capture("u", "e")
                vexo.flush()
                self.assertEqual(len(self.api.requests), 1)

    def test_a_last_retry_whose_body_the_deadline_cuts_leaves_the_circuit_closed(self):
        # As when the deadline cuts the wait for the headers: the deadline, not the API, ended the batch (SPEC C13).
        vexo = self.client([(503, {"Retry-After": "0"}, None), (200, {}, DRIP)], timeout=2, shutdown_timeout=1,
                           max_retries=1)
        vexo.capture("u", "a")
        vexo._send_queue_by_deadline()
        self.assertEqual(len(self.api.requests), 2)
        self.assertTrue(str(self.errors[-1]).startswith("vexo: batch sent, but its HTTP 200 response couldn't be read"))
        self.assertFalse(vexo._circuit_open)

    def test_shutdown_called_from_on_error_returns_and_the_send_goes_on(self):
        # On the sending thread, it can't wait for that thread or take the send lock it holds.
        self.api = FakeApi([(400, {}, None)])
        self.addCleanup(self.api.close)
        took = []

        def on_error(error):
            vexo.capture("u", "b")
            started = time.monotonic()
            vexo.shutdown()
            took.append(time.monotonic() - started)

        vexo = Vexo("test-key", host=self.api.host, flush_at=1, flush_interval=60, shutdown_timeout=2,
                    on_error=on_error)
        self.addCleanup(vexo.shutdown)
        vexo.capture("u", "a")
        vexo._worker.join(5)
        self.assertFalse(vexo._worker.is_alive())
        self.assertEqual(len(took), 1)
        self.assertLess(took[0], 0.5)
        # The send in progress sent what was queued, by shutdown()'s deadline.
        self.assertEqual(self.batches(), [["a"], ["b"]])

    def test_shutdown_called_from_on_error_again_starts_no_second_abort_timer(self):
        # An on_error that shuts the client down on each rejected batch, as on a wrong API key.
        self.api = FakeApi([(400, {}, None)] * 3)
        self.addCleanup(self.api.close)
        vexo = Vexo("test-key", host=self.api.host, flush_at=100, flush_interval=60, shutdown_timeout=5,
                    on_error=lambda error: vexo.shutdown())
        for name in "abc":
            vexo.capture("u", name)
        vexo.flush_at = 1  # three requests, each sent by this thread's flush()
        vexo.flush()
        self.assertEqual(self.batches(), [["a"], ["b"], ["c"]])
        timers = [t for t in threading.enumerate() if getattr(t, "function", None) == vexo._abort]
        self.assertEqual(len(timers), 1)

    def test_shutdown_gives_up_at_its_deadline_while_connecting_to_a_host_with_several_addresses(self):
        # A network that drops connection attempts: each connect() waits out its timeout. No packet leaves.
        attempts = []

        class Unanswered(socket.socket):
            def connect(self, address):
                attempts.append(self.gettimeout())
                time.sleep(self.gettimeout())
                raise socket.timeout("timed out")

        resolve = socket.getaddrinfo

        def slow_resolve(*args, **kwargs):  # three addresses, after a DNS lookup that takes most of the time left
            time.sleep(0.3)
            return resolve(*args, **kwargs)[:1] * 3

        for name in ("shutdown", "exit send"):  # shutdown()'s deadline, and the one the exit send passes along
            with self.subTest(name):
                del attempts[:]
                self.errors = []
                vexo = Vexo("test-key", host="http://127.0.0.1:9", timeout=5, shutdown_timeout=0.5, flush_interval=60,
                            on_error=self.errors.append)
                self.addCleanup(vexo.shutdown)
                vexo.capture("u", "e")
                with mock.patch("socket.getaddrinfo", slow_resolve), mock.patch("socket.socket", Unanswered):
                    started = time.monotonic()
                    vexo.shutdown() if name == "shutdown" else vexo._send_queue_by_deadline()
                    took = time.monotonic() - started
                self.assertLess(took, 1.0)  # not one timeout per address
                self.assertEqual(len(attempts), 1)  # none starts past the deadline
                self.assertLess(attempts[0], 0.3)  # and it waits only for what the lookup left
                self.assertEqual([len(e.batch) for e in self.errors], [1])

    def test_tries_the_next_address_when_the_system_cannot_make_a_socket_for_one(self):
        # A kernel without IPv6 refuses an AF_INET6 socket; the host's IPv4 address still works, as with
        # socket.create_connection.
        vexo = self.client([])
        resolve, real_socket = socket.getaddrinfo, socket.socket

        def ipv6_first(host, port, *args, **kwargs):
            return [(socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::1", port, 0, 0))] + resolve(host, port, *args,
                                                                                               **kwargs)

        class NoIPv6(real_socket):
            def __init__(self, family=-1, *args, **kwargs):
                if family == socket.AF_INET6:
                    raise OSError(errno.EAFNOSUPPORT, "Address family not supported by protocol")
                super().__init__(family, *args, **kwargs)

        vexo.capture("u", "a")
        with mock.patch("socket.getaddrinfo", ipv6_first), mock.patch("socket.socket", NoIPv6):
            vexo.flush()
        self.assertEqual(self.batches(), [["a"]])
        self.assertEqual(self.errors, [])

    def test_shutdown_reports_the_workers_batch_when_it_cannot_abort_its_request(self):
        # A connect the worker started before shutdown() waits out its whole timeout, and an abort can't end it:
        # shutdown() reports that batch before it returns, as the process may exit next, and only once.
        class Unanswered(socket.socket):
            def connect(self, address):
                time.sleep(self.gettimeout())
                raise socket.timeout("timed out")

        self.errors = []
        vexo = Vexo("test-key", host="http://127.0.0.1:9", timeout=3, shutdown_timeout=0.5, flush_at=1,
                    flush_interval=60, on_error=self.errors.append)
        with mock.patch("socket.socket", Unanswered):
            vexo.capture("u", "a")  # the worker sends it
            time.sleep(0.2)
            vexo.capture("u", "b")
            started = time.monotonic()
            vexo.shutdown()
            self.assertLess(time.monotonic() - started, 1.5)
            self.assertCountEqual([m["event"] for e in self.errors for m in e.batch], ["a", "b"])
            self.assertIn("vexo: shutdown deadline reached before the batch was sent", [str(e) for e in self.errors])
            vexo._worker.join(5)  # its connect ends at its timeout
        self.assertFalse(vexo._worker.is_alive())
        self.assertEqual(len(self.errors), 2)

    def test_shutdown_does_not_report_a_batch_the_api_answered_while_on_error_still_runs(self):
        # The worker is in on_error for a message the API dropped when shutdown() gives up on it: the batch was
        # delivered, so the drop is its only report.
        dropped = {"success": True, "code": 200, "data": {"accepted": 1, "dropped": [{"index": 0, "reason": "too big"}]}}
        self.api = FakeApi([(200, {}, dropped)])
        self.addCleanup(self.api.close)
        reports, in_on_error, release = [], threading.Event(), threading.Event()

        def on_error(error):
            reports.append(str(error))
            in_on_error.set()
            release.wait(5)

        vexo = Vexo("test-key", host=self.api.host, flush_at=1, flush_interval=60, shutdown_timeout=0.3,
                    on_error=on_error)
        vexo.capture("u", "a")
        self.assertTrue(in_on_error.wait(5))
        vexo.shutdown()  # the worker holds the send lock past the deadline
        release.set()
        vexo._worker.join(5)
        self.assertEqual(reports, ["vexo: the server dropped 1 message(s): too big"])

    def test_shutdown_reports_a_resend_of_failed_messages_it_cannot_abort(self):
        # The API lists the message as failed; the resend's connect then waits out its whole timeout.
        failed = {"success": True, "code": 200, "data": {"accepted": 0, "dropped": [], "failed": [{"index": 0, "reason": "retry"}]}}
        self.api = FakeApi([(200, {}, failed)])
        self.addCleanup(self.api.close)
        connects = []

        class ResendUnanswered(socket.socket):
            def connect(self, address):
                connects.append(address)
                if len(connects) > 1:
                    time.sleep(self.gettimeout())
                    raise socket.timeout("timed out")
                super().connect(address)

        self.errors = []
        vexo = Vexo("test-key", host=self.api.host, timeout=3, shutdown_timeout=0.3, flush_at=1, flush_interval=60,
                    on_error=self.errors.append)
        with mock.patch("socket.socket", ResendUnanswered):
            vexo.capture("u", "a")
            for _ in range(50):  # the resend starts after a backoff of 0.5 to 1 second
                if len(connects) > 1:
                    break
                time.sleep(0.1)
            vexo.shutdown()
            self.assertEqual([(str(e), [m["event"] for m in e.batch]) for e in self.errors],
                             [("vexo: shutdown deadline reached before the batch was sent", ["a"])])
            vexo._worker.join(5)
        self.assertEqual(len(self.errors), 1)

    def test_an_abort_while_tls_holds_the_socket_shuts_down_the_one_tls_hands_back(self):
        # TLS takes the connected socket over while it shakes hands, which leaves the tracked one without a file
        # descriptor: the abort shuts down the TLS socket when the request gets it.
        vexo = self.client([])
        raw, peer = socket.socketpair()
        self.addCleanup(peer.close)
        peer.settimeout(2)  # a socket left open fails the test instead of hanging it
        vexo._track(raw)
        wrapped = socket.socket(fileno=raw.detach())  # as ssl.SSLContext.wrap_socket does
        self.addCleanup(wrapped.close)
        vexo._abort_request()
        vexo._track(wrapped)
        self.assertEqual(peer.recv(1), b"")
        self.assertTrue(vexo._aborted_this_request())

    def test_an_abort_that_came_before_a_request_started_does_not_end_it(self):
        # A request that ended before it connected leaves the abort pending; the next one isn't the one it was for.
        vexo = self.client([])
        sock, peer = socket.socketpair()
        self.addCleanup(sock.close)
        self.addCleanup(peer.close)
        vexo._track(None)
        vexo._abort_request()
        vexo._track(None)  # the next request starts
        vexo._track(sock)
        sock.sendall(b"x")
        self.assertEqual(peer.recv(1), b"x")
        self.assertFalse(vexo._aborted_this_request())

    def test_a_5xx_cut_off_at_its_deadline_leaves_the_circuit_closed(self):
        # A deadline well above the time the status line takes on a loaded machine, and below STALL's 2 seconds.
        vexo = self.client([(503, {}, STALL), (500, {"Retry-After": "0"}, None)], shutdown_timeout=1)
        vexo.capture("u", "cut_off")
        vexo._send_queue_by_deadline()
        self.assertEqual([getattr(e, "status", None) for e in self.errors], [503])
        # The next batch still gets its retries.
        vexo.capture("u", "next")
        vexo.flush()
        self.assertEqual([r["body"]["batch"][0]["event"] for r in self.api.requests], ["cut_off", "next", "next"])
        self.assertEqual(len(self.errors), 1)

    def test_a_4xx_on_the_last_retry_leaves_the_circuit_closed(self):
        vexo = self.client([(503, {"Retry-After": "0"}, None), (400, {}, None), (500, {"Retry-After": "0"}, None)],
                           max_retries=1)
        vexo.capture("u", "rejected")
        vexo.flush()
        vexo.capture("u", "next")
        vexo.flush()
        # "next" still gets its retry after the 500.
        self.assertEqual(self.batches(), [["rejected"], ["rejected"], ["next"], ["next"]])
        self.assertEqual([getattr(e, "status", None) for e in self.errors], [400])

    def test_a_batch_that_uses_up_its_retries_on_network_errors_opens_the_circuit(self):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            refused = "http://127.0.0.1:%d" % probe.getsockname()[1]
        vexo = self.client([(500, {"Retry-After": "0"}, None)], max_retries=1)
        api_host, vexo.host = vexo.host, refused
        vexo.capture("u", "refused")
        vexo.flush()
        self.assertEqual(len(self.errors), 1)
        # The next batch gets a single attempt.
        vexo.host = api_host
        vexo.capture("u", "next")
        vexo.flush()
        self.assertEqual([r["body"]["batch"][0]["event"] for r in self.api.requests], ["next"])
        self.assertEqual([getattr(e, "status", None) for e in self.errors[1:]], [500])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_registers_the_exit_send_once_however_often_the_process_forks(self):
        self.client()
        registered = len(multiprocessing.util._afterfork_registry)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            for _ in range(3):
                pid = os.fork()
                if pid == 0:
                    os._exit(0)
                os.waitpid(pid, 0)
        self.assertEqual(len(multiprocessing.util._afterfork_registry), registered)

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_a_forked_child_does_not_abort_the_parents_request_in_flight(self):
        vexo = self.client(delay=1, flush_at=1)
        vexo.capture("u", "a")
        self.wait_for_requests(1)  # the parent's worker waits for the response, on a socket the child inherits
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
            if pid == 0:
                vexo._abort()  # what the child's shutdown does at its deadline
                os._exit(0)
            os.waitpid(pid, 0)
        vexo.flush()
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual(self.errors, [])

    def test_an_exit_send_cut_off_at_its_deadline_leaves_the_circuit_closed(self):
        # The API accepts the connection and never answers, so the request times out at the exit send's deadline.
        silent = socket.socket()
        self.addCleanup(silent.close)
        silent.bind(("127.0.0.1", 0))
        silent.listen(1)
        vexo = self.client([(500, {"Retry-After": "0"}, None)], shutdown_timeout=0.3)
        api_host, vexo.host = vexo.host, "http://127.0.0.1:%d" % silent.getsockname()[1]
        vexo.capture("u", "cut_off")
        vexo._send_queue_by_deadline()
        self.assertEqual(len(self.errors), 1)
        # The next batch still gets its retries.
        vexo.host = api_host
        vexo.capture("u", "next")
        vexo.flush()
        self.assertEqual([r["body"]["batch"][0]["event"] for r in self.api.requests], ["next", "next"])
        self.assertEqual(len(self.errors), 1)

    def test_flushes_when_the_queue_reaches_flush_at(self):
        vexo = self.client(flush_at=2)
        vexo.capture("u", "a")
        vexo.capture("u", "b")
        self.wait_for_requests(1)
        self.assertEqual(len(self.api.requests[0]["body"]["batch"]), 2)

    def test_flushes_on_the_interval(self):
        self.client(flush_interval=0.05).capture("u", "a")
        self.wait_for_requests(1)

    def test_flush_interval_0_turns_the_timer_off(self):
        vexo = self.client(flush_interval=0)
        vexo.capture("u", "a")
        time.sleep(0.3)
        self.assertEqual(self.api.requests, [], "flush_interval=0 sent without flush_at or flush()")
        vexo.flush()
        self.assertEqual(len(self.api.requests), 1)

    def test_retries_503_and_429_with_the_same_batch(self):
        vexo = self.client([(503, {"Retry-After": "0"}, {"success": False}), (429, {"Retry-After": "0"}, {"success": False})])
        vexo.capture("u", "a")
        vexo.flush()

        self.assertEqual(len(self.api.requests), 3)
        first, last = self.api.requests[0]["body"]["batch"][0], self.api.requests[2]["body"]["batch"][0]
        self.assertEqual(first["messageId"], last["messageId"])
        self.assertEqual(self.errors, [])

    def test_does_not_retry_a_4xx_and_reports_it(self):
        vexo = self.client([(401, {}, {"success": False, "message": "Permission denied"})])
        vexo.capture("u", "a")
        vexo.flush()

        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual(len(self.errors), 1)
        self.assertEqual(self.errors[0].status, 401)
        self.assertEqual(len(self.errors[0].batch), 1)

    def test_gives_up_after_max_retries(self):
        vexo = self.client([(500, {"Retry-After": "0"}, {})] * 5, max_retries=2)
        vexo.capture("u", "a")
        vexo.flush()

        self.assertEqual(len(self.api.requests), 3)
        self.assertEqual(self.errors[0].status, 500)

    def test_reports_the_messages_the_server_dropped(self):
        dropped = {"success": True, "code": 200, "data": {"accepted": 1, "dropped": [{"index": 1, "reason": "too big"}]}}
        vexo = self.client([(200, {}, dropped)])
        vexo.capture("u", "ok")
        vexo.capture("u", "too_big")
        vexo.flush()

        self.assertEqual(self.errors[0].dropped, [{"message": self.api.requests[0]["body"]["batch"][1], "reason": "too big"}])

    def test_rejects_messages_without_a_distinct_id_and_after_shutdown(self):
        vexo = self.client()
        vexo.capture("", "a")
        vexo.identify(None)
        vexo.shutdown()
        vexo.capture("u", "late")

        self.assertEqual(self.api.requests, [])
        self.assertEqual([str(error) for error in self.errors], [
            "vexo: capture needs a distinct_id and an event",
            "vexo: identify needs a distinct_id",
            "vexo: the client is shut down; message dropped",
        ])

    def test_drops_messages_once_the_queue_is_full(self):
        vexo = self.client(max_queue_size=1)
        vexo.capture("u", "a")
        vexo.capture("u", "b")
        vexo.flush()

        self.assertEqual(len(self.api.requests[0]["body"]["batch"]), 1)
        self.assertIn("queue is full", str(self.errors[0]))

    def wait_for_requests(self, count, seconds=2.0):
        deadline = time.monotonic() + seconds
        while len(self.api.requests) < count and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(len(self.api.requests), count)

    def test_keeps_sending_when_on_error_raises(self):
        # On the worker's thread, a raise ended the worker, so nothing more was sent; in capture(), it reached the
        # caller (SPEC C21).
        raised = []

        def on_error(error):
            raised.append(str(error))
            raise RuntimeError("callback failed")

        self.api = FakeApi([(400, {}, {"success": False, "message": "bad batch"})])
        self.addCleanup(self.api.close)
        vexo = Vexo("test-key", host=self.api.host, flush_at=1, flush_interval=60, on_error=on_error)
        self.addCleanup(vexo.shutdown)
        with self.assertLogs("vexo", "ERROR") as logs:
            vexo.capture("u", "a")  # flush_at=1: the worker sends it and gets the 400
            self.wait_for_requests(1)
            vexo.capture("u", "nan", {"x": float("nan")})  # dropped and reported in capture() itself
            vexo.capture("u", "b")
            self.wait_for_requests(2)
            vexo.flush()
        self.assertEqual(self.batches(), [["a"], ["b"]])
        self.assertEqual(len(raised), 2)
        # Each raise is logged once, with its traceback and the report it was handling: the worker's and capture()'s,
        # in either order. Python 3.13 and later add ": nan" to json's reason.
        self.assertEqual([r.exc_info[0] for r in logs.records], [RuntimeError] * 2)
        logged = sorted(r.getMessage() for r in logs.records)
        self.assertEqual(logged[0], 'vexo: on_error raised while reporting: '
                                    'vexo: batch rejected with HTTP 400: {"success": false, "message": "bad batch"}')
        self.assertTrue(logged[1].startswith("vexo: on_error raised while reporting: "
                                             "vexo: message dropped, it can't be sent as JSON: Out of range float"))

    def raising_on_error(self, error):
        # It doesn't repeat what it was reporting, as a logger that isn't set up wouldn't: the SDK logs that.
        raise RuntimeError("callback failed")

    def assert_logged_while_reporting(self, logs, errors):
        self.assertCountEqual([(r.getMessage(), str(r.exc_info[1])) for r in logs.records],
                              [("vexo: on_error raised while reporting: " + error, "callback failed") for error in errors])

    def test_sends_failed_messages_again_and_capture_returns_when_on_error_raises(self):
        # Reaching on_error directly, a report of dropped messages would end the send before the resend, and a message
        # that capture() drops would make it raise (SPEC C21).
        vexo = None

        class Unreadable:
            def __str__(self):
                raise ValueError("unreadable")

        class Overtaking:  # shutdown() overtakes the capture while it builds the message
            def __str__(self):
                vexo.shutdown()
                return "u"

        data = {"accepted": 0, "dropped": [{"index": 0, "reason": "too old"}], "failed": [{"index": 1, "reason": "retry"}]}
        self.api = FakeApi([(200, {}, {"success": True, "code": 200, "data": data})])
        self.addCleanup(self.api.close)
        vexo = Vexo("test-key", host=self.api.host, flush_interval=60, max_queue_size=2, on_error=self.raising_on_error)
        self.addCleanup(vexo.shutdown)
        with self.assertLogs("vexo", "ERROR") as logs:
            vexo.capture("u", "dropped")
            vexo.capture("u", "failed")
            vexo.capture("u", "full")
            vexo.capture("", "no distinct_id")
            vexo.capture(Unreadable(), "unreadable")
            vexo.capture("u", "too large", {"text": "x" * (5 * 1024 * 1024)})
            vexo.flush()
            vexo.capture(Overtaking(), "overtaken")
            vexo.capture("u", "after shutdown")
        self.assertEqual(self.batches(), [["dropped", "failed"], ["failed"]])
        self.assert_logged_while_reporting(logs, [
            "vexo: the queue is full; message dropped",
            "vexo: capture needs a distinct_id and an event",
            "vexo: message dropped, it can't be read or converted: unreadable",
            "vexo: message dropped, it is larger than 5 MB",
            "vexo: the server dropped 1 message(s): too old",
            "vexo: the client is shut down; message dropped",
            "vexo: the client is shut down; message dropped"])

    def test_shutdown_called_from_on_error_aborts_the_send_in_progress_at_its_deadline(self):
        # A body that keeps arriving: each byte arrives within `timeout`, which bounds only each read.
        self.api = FakeApi([(400, {}, None), (200, {}, DRIP)])
        self.addCleanup(self.api.close)
        errors = []

        def on_error(error):
            errors.append(error)
            if len(errors) == 1:
                vexo.capture("u", "b")
                vexo.shutdown()

        vexo = Vexo("test-key", host=self.api.host, flush_at=1, flush_interval=60, timeout=5, shutdown_timeout=0.5,
                    on_error=on_error)
        self.addCleanup(vexo.shutdown)
        vexo.capture("u", "a")
        vexo._worker.join(3)  # the deadline, 0.5 s, and the abort's grace, 0.5 s, with room for a loaded machine
        self.assertFalse(vexo._worker.is_alive())
        self.assertEqual(self.batches(), [["a"], ["b"]])
        self.assertTrue(str(errors[-1]).startswith("vexo: batch sent, but its HTTP 200 response couldn't be read"))

    def test_does_not_read_the_body_of_a_redirect(self):
        # Only its status and Location go in the report, so a body that stalls mustn't hold the send up.
        vexo = self.client([(307, {"Location": "/v1/batch"}, STALL)], timeout=5)
        vexo.capture("u", "a")
        started = time.monotonic()
        vexo.flush()
        self.assertLess(time.monotonic() - started, 1.5)  # STALL holds the rest of the body for 2 s
        self.assertEqual([str(e) for e in self.errors], ["vexo: batch rejected with HTTP 307: the SDK doesn't follow "
                                                         "redirects; check the host setting (Location: /v1/batch)"])

    def test_shutdown_returns_at_its_deadline_when_on_error_raises(self):
        # Reaching on_error directly, the report of what's dropped at the deadline would end the worker or make
        # shutdown() raise.
        self.api = FakeApi([(200, {}, STALL)])
        self.addCleanup(self.api.close)
        # flush_at=1: a is sent, and stalls, while b waits behind it.
        vexo = Vexo("test-key", host=self.api.host, flush_at=1, flush_interval=60, timeout=5, shutdown_timeout=1,
                    on_error=self.raising_on_error)
        with self.assertLogs("vexo", "ERROR") as logs:
            vexo.capture("u", "a")
            self.wait_for_requests(1)
            vexo.capture("u", "b")
            vexo.shutdown()
        self.assertEqual(self.batches(), [["a"]])
        self.assert_logged_while_reporting(logs, [
            "vexo: batch sent, but its HTTP 200 response couldn't be read: "
            "IncompleteRead(11 bytes read, 89 more expected)",
            "vexo: shutdown deadline reached; 1 message(s) dropped"])

    def test_sends_an_object_whose_attribute_lookup_raises_as_its_str(self):
        # Not a NumPy value: _json_value mustn't read attributes off an object of the caller's that it doesn't know.
        class Lazy:
            def __getattr__(self, name):
                return {}[name]  # KeyError, not AttributeError

            def __str__(self):
                return "lazy"

        vexo = self.client()
        vexo.capture("u", "e", {"x": Lazy()})
        vexo.flush()
        self.assertEqual(self.api.requests[0]["body"]["batch"][0]["properties"], {"x": "lazy"})
        self.assertEqual(self.errors, [])

    def test_sends_values_json_cannot_encode_as_strings(self):
        vexo = self.client()
        paris = timezone(timedelta(hours=1))
        vexo.capture("u", "priced", {
            "amount": Decimal("9.90"),
            "tiny": Decimal("1.5E-7"),
            "big": Decimal("1E+3"),
            "naive": datetime(2026, 1, 2),
            "aware": [datetime(2026, 11, 7, 13, 0, 0, 123456, tzinfo=paris)],
            "day": date(2026, 11, 7),
            "id": uuid.UUID("5b0c8f0e-6d1e-4f62-9d55-3f1f0f6a2b71"),
            "text": "ok\ud800",
        })
        vexo.flush()
        self.assertEqual(self.api.requests[0]["body"]["batch"][0]["properties"], {
            "amount": "9.90",
            "tiny": "0.00000015",
            "big": "1000",
            "naive": "2026-01-02T00:00:00.000Z",
            "aware": ["2026-11-07T12:00:00.123Z"],
            "day": "2026-11-07",
            "id": "5b0c8f0e-6d1e-4f62-9d55-3f1f0f6a2b71",
            "text": "ok\ud800",
        })
        self.assertEqual(self.errors, [])

    def test_drops_only_the_message_that_cannot_be_serialized(self):
        vexo = self.client()
        circular = {}
        circular["self"] = circular
        vexo.capture("u", "ok")
        vexo.capture("u", "circular", circular)
        vexo.flush()

        self.assertEqual([m["event"] for m in self.api.requests[0]["body"]["batch"]], ["ok"])
        self.assertEqual(len(self.errors), 1)
        self.assertIn("JSON", str(self.errors[0]))

    def test_reports_only_the_messages_still_unsent_when_a_resend_of_failed_messages_fails(self):
        failed = {"success": True, "code": 200, "data": {"accepted": 1, "dropped": [], "failed": [{"index": 1, "reason": "retry"}]}}
        vexo = self.client([(200, {}, failed), (500, {"Retry-After": "0"}, None)], max_retries=1)
        vexo.capture("a", "stored")
        vexo.capture("b", "failed_once")
        vexo.flush()
        self.assertEqual(len(self.api.requests), 2)
        self.assertEqual([(e.status, [m["event"] for m in e.batch]) for e in self.errors], [(500, ["failed_once"])])

    def test_does_not_retry_a_host_that_is_not_a_valid_url(self):
        vexo = self.client(max_retries=3)
        vexo.host = "http://exa mple.com"  # http.client refuses the space
        vexo.capture("u", "e")
        started = time.monotonic()
        vexo.flush()
        self.assertLess(time.monotonic() - started, 0.5)
        self.assertEqual([str(e) for e in self.errors],
                         ["vexo: batch not sent: host must be an http or https URL without a user name or password; "
                          "check the host setting or the proxy environment variables (URL can't contain control "
                          "characters. 'exa mple.com' (found at least ' '))"])

    def test_sends_again_only_the_messages_the_server_reports_as_failed(self):
        failed = {"success": True, "code": 200, "data": {"accepted": 1, "dropped": [], "failed": [{"index": 1, "reason": "retry"}]}}
        vexo = self.client([(200, {}, failed)])
        vexo.capture("a", "stored")
        vexo.capture("b", "failed_once")
        started = time.monotonic()
        vexo.flush()

        self.assertEqual(len(self.api.requests), 2)
        resent = self.api.requests[1]["body"]["batch"]
        self.assertEqual([m["event"] for m in resent], ["failed_once"])
        self.assertEqual(resent[0]["messageId"], self.api.requests[0]["body"]["batch"][1]["messageId"])
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual(self.errors, [])

    def test_stops_retrying_the_next_batches_once_one_batch_used_up_its_retries(self):
        vexo = self.client([(500, {"Retry-After": "0"}, {})] * 20, flush_at=1, max_retries=2)
        for i in range(3):
            vexo.capture("u", "e%d" % i)
        vexo.shutdown()

        # 3 attempts for the first batch, then 1 for each of the others.
        self.assertEqual(len(self.api.requests), 5)
        self.assertEqual(len(self.errors), 3)

    def test_shutdown_gives_up_at_shutdown_timeout_when_the_api_is_unreachable(self):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        self.errors = []
        vexo = Vexo("test-key", host="http://127.0.0.1:%d" % port, flush_at=1, flush_interval=60, timeout=0.5,
                    shutdown_timeout=1, on_error=self.errors.append)
        for i in range(5):
            vexo.capture("u", "e%d" % i)

        started = time.monotonic()
        vexo.shutdown()

        self.assertLess(time.monotonic() - started, 2.5)
        self.assertTrue(any("deadline" in str(e) for e in self.errors))

    def test_shutdown_aborts_the_workers_request_in_flight_at_the_deadline(self):
        vexo = self.client(delay=5, flush_at=1, timeout=30, shutdown_timeout=0.5)
        vexo.capture("u", "a")
        self.wait_for_requests(1)  # the worker's request is in flight

        started = time.monotonic()
        vexo.shutdown()

        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual([m["event"] for e in self.errors for m in getattr(e, "batch", [])], ["a"])

    def test_shutdown_aborts_the_workers_body_read_in_flight_at_the_deadline(self):
        cases = (("200", 200, STALL, "vexo: batch sent, but its HTTP 200 response couldn't be read: "),
                 # Cut off, a body that ends when the connection closes looks complete: it isn't (SPEC C25).
                 ("200, framed by close", 200, STALL_UNFRAMED,
                  "vexo: batch sent, but its HTTP 200 response couldn't be read: "),
                 ("503", 503, STALL, "vexo: batch rejected with HTTP 503: (body cut off: "),
                 ("503, framed by close", 503, STALL_UNFRAMED, "vexo: batch rejected with HTTP 503: (body cut off: "))
        for name, status, payload, message in cases:
            with self.subTest(status=name):
                vexo = self.client([(status, {}, payload)], flush_at=1, timeout=30, shutdown_timeout=0.5)
                vexo.capture("u", "a")
                self.wait_for_requests(1)
                time.sleep(0.1)  # the worker has the headers and waits for the rest of the body (STALL: 2 s)

                started = time.monotonic()
                vexo.shutdown()

                self.assertLess(time.monotonic() - started, 1.5)
                self.assertEqual(len(self.errors), 1)
                self.assertTrue(str(self.errors[0]).startswith(message), self.errors[0])
                self.assertEqual([m["event"] for m in self.errors[0].batch], ["a"])

    def test_aborts_its_own_send_at_the_deadline_while_a_body_keeps_arriving(self):
        # Each byte arrives within `timeout`, which bounds only each read, so only the deadline ends the send.
        for name in ("shutdown", "exit send"):
            with self.subTest(name):
                vexo = self.client([(200, {}, DRIP)], timeout=2, shutdown_timeout=1, max_retries=1)
                vexo.capture("u", "a")

                started = time.monotonic()
                vexo.shutdown() if name == "shutdown" else vexo._send_queue_by_deadline()

                self.assertLess(time.monotonic() - started, 2)
                self.assertEqual(len(self.errors), 1)
                self.assertTrue(str(self.errors[0]).startswith(
                    "vexo: batch sent, but its HTTP 200 response couldn't be read: "), self.errors[0])
                if name == "exit send":
                    # The exit send leaves the client open, and the abort doesn't touch its later requests: one that
                    # fails before it has a socket is a network error, retried until it opens the circuit.
                    with socket.socket() as probe:
                        probe.bind(("127.0.0.1", 0))
                        refused = "http://127.0.0.1:%d" % probe.getsockname()[1]
                    api_host, vexo.host = vexo.host, refused
                    vexo.capture("u", "refused")
                    vexo.flush()
                    self.assertEqual(len(self.errors), 2)
                    self.assertIn("Connection refused", str(self.errors[1]))
                    self.assertTrue(vexo._circuit_open)
                    vexo.host = api_host
                    vexo.capture("u", "b")
                    vexo.flush()
                    self.assertEqual(self.batches()[-1], ["b"])
                    self.assertEqual(len(self.errors), 2)

    def test_shutdown_aborts_the_workers_body_read_over_tls_at_the_deadline(self):
        # The API is HTTPS: the TLS socket, which wraps the connection's socket and detaches it, is what an abort
        # must shut down.
        with tempfile.TemporaryDirectory() as directory:
            tls = _self_signed_cert(directory)
            if tls is None:
                self.skipTest("needs the openssl command")
            self.api = FakeApi([(200, {}, STALL)], tls=tls)
        self.addCleanup(self.api.close)
        trust = mock.patch("ssl._create_default_https_context", ssl._create_unverified_context)
        trust.start()
        self.addCleanup(trust.stop)
        self.errors = []
        vexo = Vexo("test-key", host=self.api.host, flush_at=1, flush_interval=60, timeout=30, shutdown_timeout=0.5,
                    on_error=self.errors.append)
        self.addCleanup(vexo.shutdown)
        vexo.capture("u", "a")
        self.wait_for_requests(1)
        time.sleep(0.1)  # the worker has the headers and waits for the rest of the body (STALL: 2 s)

        started = time.monotonic()
        vexo.shutdown()

        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(len(self.errors), 1)
        self.assertTrue(str(self.errors[0]).startswith(
            "vexo: batch sent, but its HTTP 200 response couldn't be read: "), self.errors[0])

    def test_accepts_a_body_that_ends_after_the_deadline_before_the_send_is_aborted(self):
        # The headers arrive at 0.6 s and the body ends at 1.2 s: past the 1 s deadline, but before the abort.
        vexo = self.client([(200, {}, LATE)], delay=0.6, timeout=2, shutdown_timeout=1)
        vexo.capture("u", "a")
        vexo.shutdown()
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual(self.errors, [])

    def test_reports_a_failed_message_in_an_answer_that_ends_after_the_deadline_as_not_stored(self):
        # The answer ends past the 1 s deadline, before the abort: no resend can start, so the message is reported as
        # one the API couldn't store, not as a batch not sent.
        vexo = self.client([(200, {}, LATE_FAILED)], delay=0.6, timeout=2, shutdown_timeout=1)
        vexo.capture("u", "a")
        vexo.shutdown()
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual([(str(e), [d["message"]["event"] for d in getattr(e, "dropped", None) or []])
                          for e in self.errors], [("vexo: the server could not store 1 message(s): retry", ["a"])])

    def test_does_not_send_a_batch_shutdown_reported_when_its_connect_ends_after_the_deadline(self):
        # The worker's connect began before shutdown() and ends after the abort: the abort marked the request, so its
        # socket is shut down as soon as it has one, and the batch reported as not sent isn't sent after all.
        class SlowConnect(socket.socket):
            def connect(self, address):
                time.sleep(1.5)
                super().connect(address)

        with mock.patch("socket.socket", SlowConnect):
            vexo = self.client(flush_at=1, timeout=5, shutdown_timeout=0.5)
            vexo.capture("u", "a")
            time.sleep(0.1)
            vexo.shutdown()
            vexo._worker.join(5)
        self.assertEqual(self.api.requests, [])
        self.assertEqual([(str(e), [m["event"] for m in e.batch]) for e in self.errors],
                         [("vexo: shutdown deadline reached before the batch was sent", ["a"])])

    def test_puts_a_batch_back_in_the_queue_when_an_exit_ends_its_send(self):
        # A SystemExit or KeyboardInterrupt (a signal handler's, during flush(), say) ended the send: the batch was
        # neither sent nor reported. It goes back to the head of the queue, ahead of a message another thread queued
        # meanwhile, so shutdown() sends them in order.
        for exit_error in (SystemExit(0), KeyboardInterrupt()):
            with self.subTest(type(exit_error).__name__):
                vexo = self.client()
                vexo.capture("u", "a")
                vexo.capture("u", "b")

                def post(batch, deadline=None, exit_error=exit_error, vexo=vexo):
                    vexo.capture("u", "c")
                    raise exit_error

                with mock.patch.object(vexo, "_post", side_effect=post):
                    with self.assertRaises(type(exit_error)):
                        vexo.flush()
                vexo.shutdown()
                self.assertEqual(self.batches(), [["a", "b", "c"]])
                self.assertEqual(self.errors, [])

    def test_the_exit_sends_abort_leaves_later_retries_their_backoff(self):
        # The exit send leaves the client open, so its deadline's abort ends only the request: one that ended the
        # backoff wait too would leave every later retry in the process without one.
        vexo = self.client([(200, {}, DRIP), (503, {}, None), (503, {}, None)], timeout=2, shutdown_timeout=0.3,
                           max_retries=1)
        vexo.capture("u", "a")
        vexo._send_queue_by_deadline()  # its abort ends the dripping response
        vexo.capture("u", "b")
        started = time.monotonic()
        vexo.flush()
        self.assertGreaterEqual(time.monotonic() - started, 0.5)  # the shortest backoff
        self.assertEqual(len(self.api.requests), 3)

    def test_an_exit_as_a_batch_leaves_the_queue_puts_it_back_once(self):
        # A SystemExit or KeyboardInterrupt (a signal handler's, say) can land between the two steps that move a batch
        # from the queue to the send. Taken off the queue first, the batch was lost without a report. Now it's marked
        # in flight first, so an exit before it leaves the queue leaves it in both, and only one copy goes back. An
        # exit that the queue's del raises lands between the steps.
        for case in ("after it leaves the queue", "before it leaves the queue"):
            with self.subTest(case):
                vexo = self.client()
                vexo.capture("u", "a")
                vexo.capture("u", "b")

                class Queue(list):
                    interrupted = False

                    def __delitem__(self, index):
                        if case.startswith("after") or Queue.interrupted:
                            list.__delitem__(self, index)
                        if not Queue.interrupted:
                            Queue.interrupted = True
                            raise KeyboardInterrupt

                vexo._queue = Queue(vexo._queue)
                with self.assertRaises(KeyboardInterrupt):
                    vexo.flush()
                self.assertEqual([message["event"] for message, _, _ in vexo._queue], ["a", "b"])
                vexo.flush()
                self.assertEqual((self.batches(), self.errors), ([["a", "b"]], []))

    def test_does_not_put_back_a_batch_shutdown_reported_when_an_exit_then_ends_its_send(self):
        # shutdown() gave up on the send and reported the batch; the exit that ends the send later leaves it out of
        # the queue, where it would be reported again.
        posting = threading.Event()
        release = threading.Event()

        def post(batch, deadline=None):
            posting.set()
            release.wait(5)
            raise SystemExit(0)

        vexo = self.client(shutdown_timeout=0.3)
        with mock.patch.object(vexo, "_post", side_effect=post):
            vexo.capture("u", "a")
            sender = threading.Thread(target=vexo.flush)  # the SystemExit ends this thread quietly
            sender.start()
            self.assertTrue(posting.wait(5))
            vexo.shutdown()
            release.set()
            sender.join(5)
        self.assertEqual(vexo._queue, [])
        self.assertEqual([(str(e), [m["event"] for m in e.batch]) for e in self.errors],
                         [("vexo: shutdown deadline reached before the batch was sent", ["a"])])

    def test_a_signal_handlers_flush_or_shutdown_does_not_wait_for_a_lock_its_thread_holds(self):
        # A signal handler (SIGTERM's, say) runs on the main thread, which may hold one of the client's locks. Inside
        # capture(), which holds the queue's, the worker can't finish its send: flush() waited for it forever, and
        # shutdown() until its deadline, then dropped what capture() queued. Inside shutdown()'s abort of the worker's
        # request, which holds the abort lock, shutdown() waited forever. capture() now makes the call once it lets go
        # of the lock. A shutdown() as this thread's flush() begins sends the queue itself. A call that runs while the
        # lock is held stands in for the signal: the queue's len(), the drain flush() starts, the socket's fileno().
        script = textwrap.dedent('''
            import sys, threading, time
            from vexo import Vexo
            case, reports = sys.argv[2], []
            busy = case.startswith(("busy", "other"))  # the worker is sending, so it holds the sender's lock
            vexo = Vexo("test-key", host=sys.argv[1], flush_interval=60, shutdown_timeout=2,
                        flush_at=1 if busy or case.startswith("abort") else 100,
                        on_error=lambda e: reports.append(str(e)))
            fired = []

            def handler():
                if not fired:
                    fired.append(True)
                    if case == "drain-busy":  # the worker wakes, as when another thread's capture() reaches flush_at,
                        vexo._wake.set()  # and waits for the sender's lock, which this thread holds
                        time.sleep(0.3)
                    vexo.flush() if case.endswith("flush") else vexo.shutdown()
                    if case == "other-flush":  # another thread's capture() as this one lets go of the lock
                        wake = vexo._wake.set
                        vexo._wake.set = lambda: (setattr(vexo._wake, "set", wake), other.start(), other.join(), wake())

            def capture_other():
                started = time.monotonic()
                vexo.capture("u", "other")
                if time.monotonic() - started > 0.5:
                    reports.append("the other thread made the call")

            other = threading.Thread(target=capture_other)

            class Queue(list):
                def __len__(self):
                    handler()
                    return list.__len__(self)

            class Socket:
                def fileno(self):
                    handler()
                    return -1

            if case in ("capture", "busy", "busy-flush", "other-flush"):
                vexo.capture("u", "before")
                time.sleep(0.3)
                vexo._queue = Queue(vexo._queue)
                vexo.capture("u", "during")
            elif case.startswith("drain"):
                drain = vexo._drain
                vexo._drain = lambda *args: (handler(), drain(*args))
                vexo.capture("u", "before")
                vexo.flush()
            else:
                stuck = threading.Event()
                vexo._post = lambda batch, deadline=None: (stuck.set(), threading.Event().wait(30))
                vexo.capture("u", "before")
                stuck.wait(5)
                vexo._socket = Socket()
                vexo.shutdown()
            print([reports, len(vexo._queue)])  # the call was made: nothing is left in the queue
        ''')
        env = dict(os.environ, PYTHONPATH=CHILD_PATH, no_proxy="*")
        for case, reports, batches in (
                ("capture", [], [["before", "during"]]),
                ("busy", [], [["before"], ["during"]]),
                ("busy-flush", [], [["before"], ["during"]]),
                ("other-flush", [], [["before"], ["during"], ["other"]]),
                ("drain", [], [["before"]]),
                ("drain-busy", [], [["before"]]),
                ("abort", ["vexo: shutdown deadline reached before the batch was sent"], []),
                ("abort-flush", ["vexo: shutdown deadline reached before the batch was sent"], [])):
            with self.subTest(case):
                self.client(delay=1 if case.startswith(("busy", "other")) else 0)
                child = subprocess.run([sys.executable, "-c", script, self.api.host, case], env=env,
                                       capture_output=True, text=True, timeout=20)
                self.assertEqual((child.returncode, child.stdout.strip()), (0, repr([reports, 0])), child.stderr)
                self.assertEqual(self.batches(), batches)

    def test_a_signal_handlers_shutdown_ends_this_threads_retry_wait_at_the_deadline(self):
        # The wait began before shutdown() set the deadline, so only the abort could end it, and the abort ended only
        # the request: flush() waited out the whole Retry-After. A wait that calls shutdown() stands in for the signal.
        vexo = self.client([(503, {"Retry-After": "20"}, {"success": False})], max_retries=1, shutdown_timeout=1)
        wait = vexo._interrupt.wait

        def interrupted(seconds):
            vexo._interrupt.wait = wait
            vexo.shutdown()
            return wait(seconds)

        vexo._interrupt.wait = interrupted
        vexo.capture("u", "a")
        started = time.monotonic()
        vexo.flush()
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual([getattr(e, "status", None) for e in self.errors], [503])

    @unittest.skipUnless(HAS_MULTIPROCESS, "needs the multiprocess package")
    def test_shuts_down_at_exit_before_the_multiprocess_finalizers_run(self):
        # The constructor imports multiprocess.util, which registers multiprocess's own exit hook: registered after
        # the client's, it ran first, and its finalizers (a Queue's close, say) ran before the client's exit send, so
        # what on_error wrote to was closed.
        script = textwrap.dedent('''
            import multiprocess
            from vexo import Vexo
            vexo = Vexo("test-key", host="http://127.0.0.1:9", flush_interval=60, max_retries=0,
                        on_error=lambda error: print("on_error", flush=True))
            import multiprocess.util
            multiprocess.util.Finalize(None, lambda: print("finalizer", flush=True), exitpriority=10)
            vexo.capture("u", "e")
        ''')
        env = dict(os.environ, PYTHONPATH=CHILD_PATH, no_proxy="*")
        child = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, timeout=60)
        self.assertEqual((child.returncode, child.stdout.split()), (0, ["on_error", "finalizer"]), child.stderr)

    @unittest.skipUnless(HAS_MULTIPROCESS and hasattr(os, "fork"), "needs the multiprocess package and fork")
    def test_an_exit_hook_registered_after_the_client_can_capture_after_multiprocess_forks(self):
        # The client's exit shutdown stays where it was registered: moved ahead of a hook the app registered after it
        # (as a fork after importing multiprocess once did), it closed the client first, and the hook's capture was
        # reported as dropped.
        script = textwrap.dedent('''
            import atexit, os, sys
            from vexo import Vexo
            vexo = Vexo("test-key", host=sys.argv[1], flush_interval=60, on_error=lambda error: print(error))
            atexit.register(vexo.capture, "u", "at exit")
            import multiprocess.util
            pid = os.fork()  # a pathos pool's, say
            if pid == 0:
                os._exit(0)
            os.waitpid(pid, 0)
        ''')
        self.client()
        env = dict(os.environ, PYTHONPATH=CHILD_PATH, no_proxy="*")
        child = subprocess.run([sys.executable, "-c", script, self.api.host], env=env, capture_output=True, text=True,
                               timeout=60)
        self.assertEqual((child.returncode, child.stdout), (0, ""), child.stderr)
        self.assertEqual(self.batches(), [["at exit"]])

    def test_an_abort_that_fires_as_its_send_ends_does_not_reach_the_next_request(self):
        # The body ends at 1.2 s, just after the abort fires at the 1 s deadline (no grace), and before the abort
        # reaches the socket: here, not until the next request arrives. The exit send waits for that abort to end, so
        # the next request can't be the one it shuts down.
        vexo = self.client([(200, {}, LATE), (200, {}, LATE)], delay=0.6, timeout=5, shutdown_timeout=1)
        abort_request = vexo._abort_request

        def abort_late():
            until = time.monotonic() + 1
            while len(self.api.requests) < 2 and time.monotonic() < until:
                time.sleep(0.01)
            abort_request()

        vexo._abort_request = abort_late
        vexo.capture("u", "a")
        with mock.patch("vexo.ABORT_GRACE_SECONDS", 0):
            vexo._send_queue_by_deadline()
        vexo.capture("u", "b")
        vexo.flush()
        self.assertEqual(self.batches(), [["a"], ["b"]])
        self.assertEqual(self.errors, [])

    def test_the_exit_send_still_sends_when_no_thread_can_start(self):
        # Python 3.12.0 and 3.12.1 can't start a thread at exit, where the exit send runs.
        with mock.patch.object(threading.Timer, "start", side_effect=RuntimeError("can't create new thread")):
            vexo = self.client()
            vexo.capture("u", "a")
            vexo.shutdown()
        self.assertEqual(self.batches(), [["a"]])
        self.assertEqual(self.errors, [])

    def test_reports_its_own_abort_at_the_deadline_as_the_deadline(self):
        # A slow connect leaves the wait for the headers running past the abort, which ends the request: that isn't
        # the API closing the connection.
        silent = socket.socket()  # an API that accepts the connection and never answers
        self.addCleanup(silent.close)
        silent.bind(("127.0.0.1", 0))
        silent.listen(1)
        class SlowConnect(socket.socket):
            def connect(self, address):
                time.sleep(0.9)
                super().connect(address)

        self.errors = []
        vexo = Vexo("test-key", host="http://127.0.0.1:%d" % silent.getsockname()[1], flush_interval=60, timeout=5,
                    shutdown_timeout=1, on_error=self.errors.append)
        self.addCleanup(vexo.shutdown)
        vexo.capture("u", "a")
        with mock.patch("socket.socket", SlowConnect):
            vexo.shutdown()
        self.assertEqual([str(error) for error in self.errors],
                         ["vexo: shutdown deadline reached before the API answered"])
        self.assertEqual([m["event"] for m in self.errors[0].batch], ["a"])

    def test_reports_each_batch_at_once_without_a_request_when_the_host_is_not_an_http_or_https_url(self):
        # urllib would hand the batch to its ftp or file handler, or fail it as if the network were down (SPEC W3).
        for host in ("api.vexo.co", "localhost:8080", "ftp://127.0.0.1:9", "file:///nonexistent", "https://",
                     "http://127.0.0.1:99999", "http://127.0.0.1:80x", "http://user:secret@127.0.0.1:9", "/", " / "):
            with self.subTest(host):
                self.errors = []
                vexo = Vexo("test-key", host=host, flush_interval=60, max_retries=1, on_error=self.errors.append)
                self.addCleanup(vexo.shutdown)
                # Not wrapped: nothing leaves the process, even where a host is taken for the default one.
                with mock.patch.object(vexo, "_post", side_effect=OSError("no request in this test")) as post:
                    for event in ("a", "b"):
                        vexo.capture("u", event)
                        vexo.flush()

                # No request, no retry and no circuit: each batch is reported once, pointing at the host setting.
                self.assertEqual(post.call_count, 0)
                message = ("vexo: batch not sent: host must be an http or https URL without a user name or password; "
                           "check the host setting")
                self.assertEqual([(str(e), getattr(e, "status", None), [m["event"] for m in e.batch])
                                  for e in self.errors], [(message, None, ["a"]), (message, None, ["b"])])
                self.assertFalse(vexo._circuit_open)

    def test_shutdown_aborts_the_workers_request_stuck_in_an_https_proxys_connect(self):
        silent = socket.socket()  # a proxy that accepts the connection and never answers CONNECT
        self.addCleanup(silent.close)
        silent.bind(("127.0.0.1", 0))
        silent.listen(1)
        self.errors = []
        # Set until the request is made: urllib decides then whether to bypass the proxy.
        with mock.patch.dict(os.environ, {"https_proxy": "http://127.0.0.1:%d" % silent.getsockname()[1]}):
            os.environ.pop("no_proxy", None)
            os.environ.pop("NO_PROXY", None)
            vexo = Vexo("test-key", host="https://localhost:9", flush_at=1, timeout=30, shutdown_timeout=0.5,
                        on_error=self.errors.append)
            self.addCleanup(vexo.shutdown)
            vexo.capture("u", "a")
            time.sleep(0.3)  # the worker waits for the proxy's answer

        started = time.monotonic()
        vexo.shutdown()

        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual([m["event"] for e in self.errors for m in getattr(e, "batch", [])], ["a"])
        # The abort ended the CONNECT: the report isn't shutdown()'s own for a request it couldn't end.
        self.assertEqual(str(self.errors[0]), "vexo: shutdown deadline reached before the API answered")

    def test_a_send_by_its_deadline_returns_as_soon_as_it_has_sent(self):
        for name in ("shutdown", "exit send"):
            with self.subTest(name):
                vexo = self.client(shutdown_timeout=2)
                vexo.capture("u", "a")

                started = time.monotonic()
                vexo.shutdown() if name == "shutdown" else vexo._send_queue_by_deadline()

                self.assertLess(time.monotonic() - started, 1)
                self.assertEqual(self.batches(), [["a"]])
                self.assertEqual(self.errors, [])

    def test_shutdown_ends_the_workers_backoff_wait_at_the_deadline(self):
        vexo = self.client([(503, {"Retry-After": "30"}, {"success": False})], flush_at=1, shutdown_timeout=0.5)
        vexo.capture("u", "a")
        self.wait_for_requests(1)
        time.sleep(0.1)  # the worker is in its 30 s Retry-After wait

        started = time.monotonic()
        vexo.shutdown()

        self.assertLess(time.monotonic() - started, 1.5)
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual([m["event"] for e in self.errors for m in getattr(e, "batch", [])], ["a"])
        # The report is what the attempt got (SPEC C17).
        self.assertEqual([getattr(e, "status", None) for e in self.errors], [503])

    def test_drops_a_message_with_nan_or_infinity_at_enqueue(self):
        vexo = self.client()
        vexo.capture("u", "nan", {"x": float("nan")})
        vexo.capture("u", "inf", {"x": float("inf")})
        vexo.capture("u", "decimal_nan", {"x": Decimal("NaN")})
        vexo.capture("u", "decimal_inf", {"x": [Decimal("-Infinity")]})
        vexo.capture("u", "ok", {"x": 1.5})
        vexo.flush()

        self.assertEqual([m["event"] for m in self.api.requests[0]["body"]["batch"]], ["ok"])
        self.assertEqual(len(self.errors), 4)

    def test_drops_a_message_it_cannot_build_instead_of_raising(self):
        class Unprintable:
            def __str__(self):
                raise RuntimeError("no str()")

        class Raising:
            # str() raises an exception that holds this object, so str() of that exception raises too.
            def __str__(self):
                raise TypeError(self)

        class Ambiguous:
            # Like a pandas Series or a NumPy array: no single truth value.
            def __bool__(self):
                raise ValueError("ambiguous truth value")

        vexo = self.client()
        vexo.capture("u", "nan_time", timestamp=float("nan"))
        vexo.capture("u", "inf_time", timestamp=float("-inf"))
        vexo.capture("u", "out_of_range_time", timestamp=datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=1))))
        vexo.capture(Unprintable(), "unprintable_id")
        vexo.capture("u", "unprintable_message_id", message_id=Unprintable())
        vexo.capture("u", "ambiguous_properties", Ambiguous())
        vexo.identify(Ambiguous())
        vexo.capture("u", "unprintable_property", {"x": Unprintable()})
        vexo.capture(Raising(), "raising_id")
        vexo.capture("u", "raising_property", {"x": Raising()})
        vexo.capture("u", "ok")
        vexo.flush()

        self.assertEqual([m["event"] for m in self.api.requests[0]["body"]["batch"]], ["ok"])
        self.assertEqual([type(error) for error in self.errors], [VexoError] * 10)
        self.assertEqual([str(error).split(": ")[1] for error in self.errors],
                         ["message dropped, it can't be read or converted"] * 7
                         + ["message dropped, it can't be sent as JSON"]
                         + ["message dropped, it can't be read or converted", "message dropped, it can't be sent as JSON"])
        self.assertEqual(str(self.errors[0]), "vexo: message dropped, it can't be read or converted: "
                                              "cannot convert float NaN to integer")
        self.assertEqual(str(self.errors[8]), "vexo: message dropped, it can't be read or converted: TypeError")

    def test_reports_a_message_that_shutdown_overtakes_while_it_is_being_queued(self):
        entered, release = threading.Event(), threading.Event()

        class Slow:
            def __str__(self):
                entered.set()
                release.wait(5)
                return "slow"

        vexo = self.client()
        thread = threading.Thread(target=vexo.capture, args=("u", "late", {"x": Slow()}))
        thread.start()
        self.assertTrue(entered.wait(5))
        vexo.shutdown()
        release.set()
        thread.join(5)
        vexo.flush()
        self.assertEqual(self.api.requests, [])
        self.assertEqual([str(error) for error in self.errors], ["vexo: the client is shut down; message dropped"])

    @mock.patch.dict(os.environ, {"no_proxy": "*"})
    def test_a_spawned_child_sends_what_its_threads_capture_after_its_target_returns(self):
        # A spawned child ends with sys.exit, so the client's atexit hook runs after the child's threads finish. On
        # Python 3.12 and before, the exit finalizer runs earlier, when the target returns, and must leave the client
        # open for them.
        self.client()
        child = multiprocessing.get_context("spawn").Process(target=_capture_after_the_target_returns,
                                                             args=(self.api.host,))
        child.start()
        child.join(timeout=30)
        self.wait_for_requests(1, seconds=5)
        events = [m["event"] for r in self.api.requests for m in r["body"]["batch"]]
        self.assertEqual(events, ["after_the_target"])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    @mock.patch.dict(os.environ, {"no_proxy": "*"})
    def test_a_pool_worker_sends_its_queue_when_it_exits(self):
        # A multiprocessing child doesn't run the atexit handlers it inherited. maxtasksperchild=1 ends each child
        # after one task, as a recycled worker does; flush_interval 60 leaves the event queued until then.
        global _pool_client
        for created in ("before the fork", "in the child"):
            with self.subTest(client=created):
                _pool_client = self.client(flush_interval=60)
                options = {} if created == "before the fork" else {
                    "initializer": _create_pool_client, "initargs": (self.api.host,)}
                # The pool forks again from its handler thread to replace a worker, so ignore the warning throughout.
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", DeprecationWarning)
                    pool = multiprocessing.get_context("fork").Pool(1, maxtasksperchild=1, **options)
                    try:
                        pool.map_async(_capture_in_pool, ["first", "second"]).get(timeout=10)
                        pool.close()
                        pool.join()
                    finally:
                        pool.terminate()
                self.wait_for_requests(2, seconds=5)
                events = sorted(m["event"] for r in self.api.requests for m in r["body"]["batch"])
                self.assertEqual(events, ["first", "second"])

    @unittest.skipUnless(hasattr(os, "fork") and HAS_MULTIPROCESS, "needs fork and the multiprocess package")
    @mock.patch.dict(os.environ, {"no_proxy": "*"})
    def test_a_multiprocess_pool_worker_sends_its_queue_when_it_exits(self):
        # multiprocess is a copy of multiprocessing that pickles with dill (pathos uses it).
        import multiprocess
        global _pool_client
        for created in ("before the fork", "in the child"):
            with self.subTest(client=created):
                _pool_client = self.client(flush_interval=60)
                options = {} if created == "before the fork" else {
                    "initializer": _create_pool_client, "initargs": (self.api.host,)}
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", DeprecationWarning)
                    pool = multiprocess.get_context("fork").Pool(1, maxtasksperchild=1, **options)
                    try:
                        pool.map_async(_capture_in_pool, ["first", "second"]).get(timeout=10)
                        pool.close()
                        pool.join()
                    finally:
                        pool.terminate()
                self.wait_for_requests(2, seconds=5)
                events = sorted(m["event"] for r in self.api.requests for m in r["body"]["batch"])
                self.assertEqual(events, ["first", "second"])

    @unittest.skipUnless(hasattr(os, "fork") and HAS_MULTIPROCESS, "needs fork and the multiprocess package")
    def test_a_multiprocess_worker_sends_its_queue_when_multiprocess_is_imported_after_the_client(self):
        self.client()
        script = textwrap.dedent('''
            import sys, warnings
            from vexo import Vexo
            vexo = Vexo("test-key", host=sys.argv[1], flush_interval=60)
            import multiprocess

            def task(event):
                vexo.capture("pool", event)

            if __name__ == "__main__":
                warnings.simplefilter("ignore", DeprecationWarning)
                pool = multiprocess.get_context("fork").Pool(1, maxtasksperchild=1)
                pool.map(task, ["first", "second"])
                pool.close()
                pool.join()
        ''')
        env = dict(os.environ, PYTHONPATH=CHILD_PATH, no_proxy="*")
        subprocess.run([sys.executable, "-c", script, self.api.host], env=env, check=True, timeout=60)
        events = sorted(m["event"] for r in self.api.requests for m in r["body"]["batch"])
        self.assertEqual(events, ["first", "second"])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    @mock.patch.dict(os.environ, {"no_proxy": "*"})
    def test_a_forked_child_keeps_sending_what_its_threads_capture_after_its_target_returns(self):
        # Before Python 3.13, multiprocessing runs the exit finalizer as soon as the target returns, while the child's
        # other threads may still capture; what they capture is still sent on the flush interval, and retried, as in
        # 0.1.0.
        global _pool_client
        _pool_client = self.client(responses=[(500, {"Retry-After": "0"}, None)], flush_interval=0.1,
                                   shutdown_timeout=0.1)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            child = multiprocessing.get_context("fork").Process(target=_capture_from_a_thread_that_outlives_the_target)
            child.start()
            child.join(10)
        self.wait_for_requests(2, seconds=5)
        self.assertEqual([m["event"] for r in self.api.requests for m in r["body"]["batch"]], ["late", "late"])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    @mock.patch.dict(os.environ, {"no_proxy": "*"})
    def test_a_forked_child_queues_what_its_threads_capture_while_its_exit_send_runs(self):
        # The API takes 0.5 s, so the thread captures while the exit send is in flight.
        global _pool_client
        _pool_client = self.client(delay=0.5)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            child = multiprocessing.get_context("fork").Process(target=_capture_while_the_exit_send_runs)
            child.start()
            child.join(10)
        self.assertEqual(sorted(m["event"] for r in self.api.requests for m in r["body"]["batch"]), ["during", "first"])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    @mock.patch.dict(os.environ, {"no_proxy": "*"})
    def test_a_forked_child_sends_everything_a_thread_captures_for_longer_than_shutdown_timeout(self):
        # The thread captures for over 0.5 s after the target returns, then flushes; the exit send has 0.3 s.
        global _pool_client
        _pool_client = self.client(delay=0.03, flush_interval=0.05, shutdown_timeout=0.3)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            child = multiprocessing.get_context("fork").Process(target=_capture_from_a_busy_thread)
            child.start()
            child.join(10)
        events = [m["event"] for r in self.api.requests for m in r["body"]["batch"]]
        self.assertEqual(sorted(events), sorted("busy%d" % i for i in range(100)))

    def test_the_exit_send_sends_only_what_was_queued_when_it_started(self):
        vexo = self.client(delay=0.2)
        for event in "abcd":
            vexo.capture("u", event)
        # Batches of 3 from here, lowered after queueing so the worker isn't woken; "late" never fills one.
        vexo.flush_at = 3
        late = threading.Timer(0.1, vexo.capture, args=("u", "late"))
        late.start()
        vexo._send_queue_by_deadline()
        late.join()
        self.assertEqual(self.batches(), [["a", "b", "c"], ["d"]])
        vexo.flush()
        self.assertEqual(self.batches(), [["a", "b", "c"], ["d"], ["late"]])

    def test_the_exit_send_drops_only_what_was_queued_when_it_started(self):
        vexo = self.client(delay=0.6, max_retries=0, shutdown_timeout=0.3)
        for event in "abcd":
            vexo.capture("u", event)
        vexo.flush_at = 2  # Batches of 2 from here. The worker that "late" wakes waits for the exit send to finish.
        late = threading.Timer(0.1, vexo.capture, args=("u", "late"))
        late.start()
        vexo._send_queue_by_deadline()
        late.join()
        self.assertEqual([[m["event"] for m in e.batch] for e in self.errors], [["a", "b"], ["c", "d"]])
        self.assertEqual(str(self.errors[1]), "vexo: shutdown deadline reached; 2 message(s) dropped")

    def test_the_exit_send_ends_its_retry_wait_at_its_deadline(self):
        # Each cause is retried after a wait of at least 0.5 s; the exit send has 0.1 s. The report is what the last
        # attempt got (SPEC C17), except after a resend of failed messages, which the API didn't store.
        failed = {"success": True, "code": 200, "data": {"accepted": 0, "dropped": [],
                                                         "failed": [{"index": 0, "reason": "retry"}]}}
        not_sent = "vexo: shutdown deadline reached before the batch was sent"
        causes = (("HTTP 503", [(503, {"Retry-After": "5"}, None)], "vexo: batch rejected with HTTP 503: "),
                  ("cut-off 2xx", [(200, {}, BREAK_OFF)], "vexo: batch sent, but its HTTP 200 response couldn't be read: "),
                  ("failed message", [(200, {}, failed)], not_sent),
                  # The resend's wait is at least 1 s; the 503 before it doesn't count any more.
                  ("failed message after a 503", [(503, {"Retry-After": "0"}, None), (200, {}, failed)], not_sent))
        for cause, responses, message in causes:
            with self.subTest(cause=cause):
                # Long enough for two requests on a loaded machine in the last case.
                timeout = 0.5 if len(responses) > 1 else 0.1
                self.assert_exit_send_ends_its_retry_wait(self.client(responses=responses, shutdown_timeout=timeout),
                                                          message)
        with self.subTest(cause="refused connection"):
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]
            self.errors = []
            vexo = Vexo("test-key", host="http://127.0.0.1:%d" % port, flush_interval=60, shutdown_timeout=0.1,
                        on_error=self.errors.append)
            self.addCleanup(vexo.shutdown)
            self.assert_exit_send_ends_its_retry_wait(vexo, "<urlopen error ")

    def assert_exit_send_ends_its_retry_wait(self, vexo, message):
        vexo.capture("u", "e")
        started = time.monotonic()
        vexo._send_queue_by_deadline()
        self.assertLess(time.monotonic() - started, vexo.shutdown_timeout + 0.3)
        self.assertEqual(len(self.errors), 1)
        self.assertTrue(str(self.errors[0]).startswith(message), self.errors[0])

    def test_the_exit_send_reports_the_timeout_it_gives_up_on_at_its_deadline(self):
        # The API accepts the connection and never answers, so the request times out at the deadline.
        silent = socket.socket()
        self.addCleanup(silent.close)
        silent.bind(("127.0.0.1", 0))
        silent.listen(1)
        self.errors = []
        vexo = Vexo("test-key", host="http://127.0.0.1:%d" % silent.getsockname()[1], flush_interval=60,
                    shutdown_timeout=0.3, on_error=self.errors.append)
        self.addCleanup(vexo.shutdown)
        vexo.capture("u", "e")
        vexo._send_queue_by_deadline()
        self.assertEqual(len(self.errors), 1)
        self.assertIn("timed out", str(self.errors[0]))

    def batches(self):
        return [[m["event"] for m in r["body"]["batch"]] for r in self.api.requests]

    def test_shutdown_from_another_thread_while_the_exit_send_runs_keeps_its_deadline(self):
        # The worker is sending when the exit send starts, and shutdown() starts while the exit send waits for it.
        for i in range(5):
            with self.subTest(run=i):
                vexo = self.client(delay=0.3, flush_at=1)
                vexo.capture("u", "e%d" % i)
                time.sleep(0.05)
                raised = []

                def stop():
                    time.sleep(0.05)
                    try:
                        vexo.shutdown()
                    except Exception as error:  # noqa: BLE001
                        raised.append(error)

                stopper = threading.Thread(target=stop)
                stopper.start()
                vexo._send_queue_by_deadline()
                stopper.join(5)
                self.assertEqual(raised, [])
                self.assertEqual(self.errors, [])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    @mock.patch.dict(os.environ, {"no_proxy": "*"})
    def test_a_forked_child_gives_up_its_exit_send_at_shutdown_timeout(self):
        # The API accepts the connection and never answers. With flush_at 1 the worker is already sending at exit.
        for flush_at, sender in ((20, "the exit send"), (1, "the worker")):
            with self.subTest(sender=sender):
                self.assert_forked_child_gives_up_at_shutdown_timeout(flush_at)

    def assert_forked_child_gives_up_at_shutdown_timeout(self, flush_at):
        global _pool_client
        silent = socket.socket()
        self.addCleanup(silent.close)
        silent.bind(("127.0.0.1", 0))
        silent.listen(1)
        self.errors = []
        _pool_client = Vexo("test-key", host="http://127.0.0.1:%d" % silent.getsockname()[1], max_retries=0,
                            flush_at=flush_at, flush_interval=60, timeout=10, shutdown_timeout=0.5,
                            on_error=self.errors.append)
        self.addCleanup(_pool_client.shutdown)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            child = multiprocessing.get_context("fork").Process(target=_capture_and_let_the_worker_start,
                                                                 args=("slow",))
            started = time.monotonic()
            child.start()
            child.join(15)
        self.assertLess(time.monotonic() - started, 3)
        silent.settimeout(1)
        try:
            silent.accept()[0].close()
        except socket.timeout:
            self.fail("the child never sent its queue")

    @unittest.skipUnless(hasattr(os, "fork") and sys.version_info >= (3, 13),
                         "needs fork; before 3.13 the exit finalizer runs before the child's threads finish")
    def test_a_forked_child_reports_what_it_captures_after_its_exit_shutdown(self):
        # From 3.13 the exit finalizer runs after the child's threads finish, so it shuts the client down, and a
        # capture from a later finalizer is reported instead of being left in a queue that nothing sends.
        script = textwrap.dedent('''
            import multiprocessing, multiprocessing.util, socket
            from vexo import Vexo
            closed = socket.socket()
            closed.bind(("127.0.0.1", 0))
            port = closed.getsockname()[1]
            closed.close()
            vexo = Vexo("test-key", host="http://127.0.0.1:%d" % port, max_retries=0, flush_interval=60,
                        on_error=lambda error: print(error, flush=True))

            def target():
                multiprocessing.util.Finalize(None, vexo.capture, args=("u", "late"), exitpriority=50)

            if __name__ == "__main__":
                child = multiprocessing.get_context("fork").Process(target=target)
                child.start()
                child.join()
        ''')
        env = dict(os.environ, PYTHONPATH=CHILD_PATH, no_proxy="*")
        result = subprocess.run([sys.executable, "-c", script], env=env, check=True, timeout=30, capture_output=True,
                                text=True)
        self.assertEqual(result.stdout.splitlines(), ["vexo: the client is shut down; message dropped"])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    @mock.patch.dict(os.environ, {"no_proxy": "*"})
    def test_a_pool_worker_reports_to_a_multiprocessing_queue_as_it_exits(self):
        # A worker's first put on a multiprocessing Queue registers a finalizer that closes the queue as the worker
        # exits; a report put after it is lost.
        global _pool_client, _pool_reports
        context = multiprocessing.get_context("fork")
        _pool_reports = context.Queue()
        closed = socket.socket()
        closed.bind(("127.0.0.1", 0))
        port = closed.getsockname()[1]
        closed.close()
        _pool_client = Vexo("test-key", host="http://127.0.0.1:%d" % port, max_retries=0, flush_interval=60,
                            on_error=lambda error: _pool_reports.put("on_error"))
        self.addCleanup(_pool_client.shutdown)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pool = context.Pool(1, maxtasksperchild=1)
            try:
                pool.map_async(_report_and_capture_in_pool, ["first"]).get(timeout=10)
                pool.close()
                pool.join()
            finally:
                pool.terminate()
        reports = []
        try:
            while len(reports) < 2:
                reports.append(_pool_reports.get(timeout=5))
        except queue.Empty:
            pass
        self.assertEqual(reports, ["task ran", "on_error"])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_what_on_error_prints_as_a_forked_child_exits_reaches_stdout(self):
        # From Python 3.13, a fork child flushes stdout before it runs its exit finalizers, then calls os._exit.
        for then in ("returns", "raises"):
            with self.subTest(on_error=then):
                self.assert_forked_child_prints_on_error(then)

    def assert_forked_child_prints_on_error(self, then):
        script = textwrap.dedent('''
            import multiprocessing, socket, sys
            from vexo import Vexo
            closed = socket.socket()
            closed.bind(("127.0.0.1", 0))
            port = closed.getsockname()[1]
            closed.close()

            def on_error(error):
                print("on_error")
                if sys.argv[1] == "raises":
                    raise RuntimeError("on_error failed")

            vexo = Vexo("test-key", host="http://127.0.0.1:%d" % port, max_retries=0, flush_interval=60,
                        on_error=on_error)

            def capture():
                vexo.capture("u", "event")

            if __name__ == "__main__":
                child = multiprocessing.get_context("fork").Process(target=capture)
                child.start()
                child.join()
        ''')
        env = dict(os.environ, PYTHONPATH=CHILD_PATH, no_proxy="*")
        result = subprocess.run([sys.executable, "-c", script, then], env=env, check=True, timeout=30,
                                capture_output=True, text=True)
        self.assertEqual(result.stdout.splitlines(), ["on_error"])

    @unittest.skipUnless("forkserver" in multiprocessing.get_all_start_methods(), "needs forkserver")
    def test_a_forkserver_pool_worker_sends_its_queue_when_it_exits(self):
        # forkserver, the Linux default from Python 3.14, imports the main module before each worker runs its target
        # (once in the server from 3.14, in each worker before that), so the client the module creates already exists
        # when multiprocessing runs its after-fork hooks.
        self.client()
        script = textwrap.dedent('''
            import multiprocessing, os
            from vexo import Vexo
            vexo = Vexo("test-key", host=os.environ["VEXO_TEST_HOST"], flush_interval=60)

            def capture(event):
                vexo.capture("pool", event)

            if __name__ == "__main__":
                pool = multiprocessing.get_context("forkserver").Pool(1, maxtasksperchild=1)
                pool.map(capture, ["first", "second"])
                pool.close()
                pool.join()
        ''')
        env = dict(os.environ, PYTHONPATH=CHILD_PATH, no_proxy="*", VEXO_TEST_HOST=self.api.host)
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "forkserver_pool.py")
            with open(path, "w") as file:
                file.write(script)
            subprocess.run([sys.executable, path], env=env, check=True, timeout=60)
        self.wait_for_requests(2, seconds=5)
        events = sorted(m["event"] for r in self.api.requests for m in r["body"]["batch"])
        self.assertEqual(events, ["first", "second"])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_sends_the_queue_when_a_script_or_its_forked_child_exits_normally(self):
        # gunicorn's workers are forked children that end with sys.exit, so they exit like a script does.
        self.client()
        script = textwrap.dedent('''
            import os, sys, warnings
            from vexo import Vexo
            vexo = Vexo("test-key", host=sys.argv[1], flush_interval=60)
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
            if pid == 0:
                vexo.capture("child", "from_child")
                sys.exit(0)
            os.waitpid(pid, 0)
            vexo.capture("parent", "from_parent")
        ''')
        env = dict(os.environ, PYTHONPATH=CHILD_PATH, no_proxy="*")
        subprocess.run([sys.executable, "-c", script, self.api.host], env=env, check=True, timeout=30)
        events = sorted(m["event"] for r in self.api.requests for m in r["body"]["batch"])
        self.assertEqual(events, ["from_child", "from_parent"])

    def test_shuts_down_once_before_the_exit_hooks_registered_before_the_client(self):
        # An exit hook registered before the client, such as one that closes the reporter on_error writes to, runs
        # after the client's shutdown, so it still sees what shutdown reports. Only a multiprocessing child needs the
        # exit finalizer too; in other processes a second shutdown could wait out the abort grace again.
        script = textwrap.dedent('''
            import atexit, socket, sys
            from vexo import Vexo
            atexit.register(print, "hook closed")
            closed = socket.socket()
            closed.bind(("127.0.0.1", 0))
            port = closed.getsockname()[1]
            closed.close()
            class Counting(Vexo):
                def shutdown(self):
                    print("shutdown")
                    super().shutdown()
            vexo = Counting("test-key", host="http://127.0.0.1:%d" % port, max_retries=0, flush_interval=60,
                            on_error=lambda error: print("on_error"))
            vexo.capture("u", "event")
        ''')
        env = dict(os.environ, PYTHONPATH=CHILD_PATH, no_proxy="*")
        result = subprocess.run([sys.executable, "-c", script], env=env, check=True, timeout=30, capture_output=True,
                                text=True)
        self.assertEqual(result.stdout.splitlines(), ["shutdown", "on_error", "hook closed"])

    @unittest.skipUnless(hasattr(os, "fork"), "needs fork")
    def test_a_forked_child_sends_from_its_own_thread(self):
        # macOS looks up system proxies through Objective-C, which isn't fork safe; read proxies from the environment.
        os.environ.setdefault("no_proxy", "*")
        vexo = self.client(flush_at=1)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:
            vexo.capture("child", "from_child")
            deadline = time.monotonic() + 3
            while vexo._queue and time.monotonic() < deadline:
                time.sleep(0.01)
            time.sleep(0.2)
            os._exit(0)
        os.waitpid(pid, 0)
        self.wait_for_requests(1)
        self.assertEqual(self.api.requests[0]["body"]["batch"][0]["event"], "from_child")


if __name__ == "__main__":
    unittest.main()
