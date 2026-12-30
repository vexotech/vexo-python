"""Tests may connect only to this machine: a connection to any other host fails before a byte leaves the process, so no
test can reach Vexo's production API (api.vexo.co, the default host), as tests of another Vexo SDK did once and nearly
did again.

The tests package imports this first. A forked or spawned child process has it too, and a child that a test starts with
subprocess loads it through tests/child_site/sitecustomize.py on its PYTHONPATH. socket.getaddrinfo refuses a host
name before it is looked up, which covers socket.create_connection and urllib; socket.socket.connect and connect_ex
refuse an address, or a name that connect would look up itself. Through a proxy (https_proxy or http_proxy pointing at
this machine, say), those see only the proxy, so http.client's set_tunnel refuses the host a CONNECT would ask for, and
putrequest the host of an absolute URL, both before anything is sent. Each refused attempt is written to stderr at
once, and fails the run when the process exits, unless the canary test took it. A forked multiprocessing child ends
with os._exit, which skips that check: its attempt is still refused, and shows only on stderr.
"""
import atexit
import http.client
import os
import socket
import sys
import traceback
import urllib.parse

LOOPBACK = {"127.0.0.1", "::1", "localhost"}
_refused = []


class LoopbackOnly(OSError):
    """A connection a test tried to make beyond this machine."""


def check(host):
    if isinstance(host, bytes):
        host = host.decode("ascii", "replace")
    if host in LOOPBACK:
        return
    error = LoopbackOnly("loopback-only guard: a test tried to connect to %s; tests may connect only to 127.0.0.1, ::1 "
                         "and localhost" % host)
    report = "%s\n%s" % (error, "".join(traceback.format_stack()[:-1]))
    sys.stderr.write(report + "\n")
    _refused.append(report)
    raise error


def take_refused():
    """The attempts refused since the last call, which then no longer fail the run: for the canary test."""
    taken = list(_refused)
    del _refused[:]
    return taken


_getaddrinfo = socket.getaddrinfo


def _guarded_getaddrinfo(host, *args, **kwargs):
    if host is not None:  # None: this machine's own addresses
        check(host)
    return _getaddrinfo(host, *args, **kwargs)


def _guarded(connect):
    def guarded(self, address):
        if self.family in (socket.AF_INET, socket.AF_INET6):  # a Unix socket's path stays on this machine
            check(address[0])
        return connect(self, address)
    return guarded


_set_tunnel = http.client.HTTPConnection.set_tunnel
_putrequest = http.client.HTTPConnection.putrequest


def _guarded_set_tunnel(self, *args, **kwargs):
    _set_tunnel(self, *args, **kwargs)
    check(self._tunnel_host)  # as set_tunnel parsed it: without a port or brackets


def _guarded_putrequest(self, method, url, *args, **kwargs):
    if "://" in url:  # a request through an HTTP proxy names the host it is for
        check(urllib.parse.urlsplit(url).hostname)
    return _putrequest(self, method, url, *args, **kwargs)


socket.getaddrinfo = _guarded_getaddrinfo
socket.socket.connect = _guarded(socket.socket.connect)
socket.socket.connect_ex = _guarded(socket.socket.connect_ex)
http.client.HTTPConnection.set_tunnel = _guarded_set_tunnel
http.client.HTTPConnection.putrequest = _guarded_putrequest


@atexit.register
def _fail_the_run():
    # Registered first, so it runs after every other exit handler, a client's exit send included.
    if _refused:
        sys.stderr.write("loopback-only guard: %d connection(s) beyond this machine were refused; see above\n"
                         % len(_refused))
        sys.stderr.flush()
        os._exit(1)
