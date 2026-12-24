"""DNS caching and detection of dead hosts."""
import socket
import time

import requests

from config import DNS_FAIL_TTL, DNS_TTL

_original_getaddrinfo = socket.getaddrinfo
_dns_cache = {}
_dns_failed = {}


def _cached_getaddrinfo(host, port, *args, **kwargs):
    key = (host, port, args, tuple(sorted(kwargs.items())))
    now = time.time()
    hit = _dns_cache.get(key)
    if hit and hit[0] > now:
        return hit[1]
    if _dns_failed.get(host, 0) > now:
        raise socket.gaierror(socket.EAI_NONAME, "cached DNS failure")
    try:
        result = _original_getaddrinfo(host, port, *args, **kwargs)
    except socket.gaierror:
        _dns_failed[host] = now + DNS_FAIL_TTL
        raise
    _dns_cache[key] = (now + DNS_TTL, result)
    return result


DEAD_HOST_HINTS = ("NameResolution", "Name or service not known", "cached DNS failure",
                   "Connection refused", "No route to host", "Network is unreachable")


def install_dns_cache():
    socket.getaddrinfo = _cached_getaddrinfo


def resolve_uncached(host, port):
    return _original_getaddrinfo(host, port)


def forget_dns_failures():
    _dns_failed.clear()


def is_dead_host_error(e: Exception) -> bool:
    if isinstance(e, (requests.exceptions.ConnectTimeout, requests.exceptions.SSLError)):
        return True
    return isinstance(e, requests.exceptions.ConnectionError) and any(h in str(e) for h in DEAD_HOST_HINTS)
