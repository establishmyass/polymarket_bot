"""URL policy for operator-supplied network destinations."""

import asyncio
import ipaddress
import re
import socket
from urllib.parse import urlsplit

import httpx

_LOCAL = tuple(ipaddress.ip_network(n) for n in (
    "127.0.0.0/8", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "::1/128", "fc00::/7",
))
_METADATA = ipaddress.ip_address("fd00:ec2::254")


def local_host(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address != _METADATA and any(address in network for network in _LOCAL)


def validate_endpoint(value: str, *, allow_local: bool = False, query: bool = False) -> str:
    """Accept HTTPS or explicit, opted-in local HTTP. Reject alternate numeric IP spellings."""
    try:
        parts = urlsplit(value)
        host = (parts.hostname or "").lower().rstrip(".")
        if (
            not host or len(value) > 2048 or parts.username is not None or parts.port == 0
            or parts.fragment or (not query and parts.query) or "%" in host
            or "\\" in value or any(ord(c) <= 32 or ord(c) >= 127 for c in value)
            or host in ("metadata", "metadata.google.internal") or host.endswith(".internal")
            or httpx.URL(value).raw_host.decode().rstrip(".").lower() != host
        ):
            raise ValueError
        if local_host(host):
            if allow_local and parts.scheme in ("http", "https"):
                return value
            raise ValueError
        if parts.scheme != "https":
            raise ValueError
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            if not re.fullmatch(r"(?i)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z][a-z0-9-]{0,62}", host):
                raise ValueError from None
        else:
            if not address.is_global or address.is_multicast or address.is_reserved:
                raise ValueError
    except (ValueError, httpx.InvalidURL, UnicodeError):
        raise ValueError("Use HTTPS with a public host, or explicitly allow a local address.") from None
    return value


class EndpointTransport(httpx.AsyncHTTPTransport):
    """Connect to the checked IP so a second DNS lookup cannot change the destination."""

    def __init__(self, *, allow_local: bool = False) -> None:
        super().__init__(limits=httpx.Limits(max_keepalive_connections=0))
        self.allow_local = allow_local

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        host = url.raw_host.decode()
        try:
            validate_endpoint(str(url), allow_local=self.allow_local, query=True)
            async with asyncio.timeout(request.extensions.get("timeout", {}).get("connect", 10)):
                results = await asyncio.get_running_loop().getaddrinfo(
                    host, url.port or (443 if url.scheme == "https" else 80), type=socket.SOCK_STREAM
                )
            addresses = [row[4][0] for row in results]
            for address in addresses:
                validate_endpoint(
                    str(url.copy_with(host=address)), query=True,
                    allow_local=self.allow_local and local_host(host),
                )
        except (OSError, ValueError, httpx.InvalidURL):
            raise httpx.ConnectError("Cannot safely resolve this endpoint.", request=request) from None
        if not addresses:
            raise httpx.ConnectError("No endpoint address.", request=request)
        # Keep the original Host header, certificate name and URL for same-origin checks.
        target = next((ip for ip in addresses if ":" not in ip), addresses[0])
        pinned = httpx.Request(
            request.method, url.copy_with(host=target), headers=request.headers,
            stream=request.stream, extensions={**request.extensions, "sni_hostname": host},
        )
        return await super().handle_async_request(pinned)
