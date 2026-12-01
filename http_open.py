"""One place that builds and opens URLs, so every caller gets the scheme check."""
from __future__ import annotations

import urllib.parse
import urllib.request
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from http.client import HTTPResponse

_ALLOWED_SCHEMES = ("https://", "http://")
_OPENER = urllib.request.build_opener()


def build_request(url: str) -> urllib.request.Request:
    """Request for an http(s) URL; any other scheme (file:, ftp:, ...) raises."""
    if url[:len("https://")].lower() == "https://":
        return urllib.request.Request("https://" + url[len("https://"):])
    if url[:len("http://")].lower() == "http://":
        return urllib.request.Request("http://" + url[len("http://"):])
    raise ValueError(f"refusing to open a non-http(s) URL: {urllib.parse.urlsplit(url).scheme or url}")


def open_http(request: urllib.request.Request, timeout: float | None = None) -> HTTPResponse:
    """Open an http(s) request; refuse file:, ftp: and other schemes."""
    if not request.full_url.lower().startswith(_ALLOWED_SCHEMES):
        raise ValueError(f"refusing to open a non-http(s) URL: {urllib.parse.urlsplit(request.full_url).scheme}")
    response: HTTPResponse = _OPENER.open(request) if timeout is None else _OPENER.open(request, timeout=timeout)
    return response
