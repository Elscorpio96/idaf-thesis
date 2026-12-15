"""Minimal WebHDFS client (Python standard library only, so it runs inside the Hadoop image).

Simple authentication: the caller names the user with `user.name`, as HDFS does without Kerberos.
The testbed uses this to model valid but stolen credentials: the attacker container sends requests
as an existing workload user, and the NameNode audit log records the attacker's IP.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request


class WebHDFSError(Exception):
    def __init__(self, status: int, body: str):
        super().__init__(f"HTTP {status}: {body[:300]}")
        self.status = status


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):          # handle the DataNode redirect ourselves
        return None


_opener = urllib.request.build_opener(_NoRedirect)


class WebHDFS:
    def __init__(self, namenode: str = "http://namenode:9870", user: str = "hadoop", timeout: float = 60.0):
        self.base = namenode.rstrip("/") + "/webhdfs/v1"
        self.user = user
        self.timeout = timeout

    def _url(self, path: str, op: str, user: str | None, **params) -> str:
        q = {"op": op, "user.name": user or self.user}
        q.update({k: (str(v).lower() if isinstance(v, bool) else v) for k, v in params.items() if v is not None})
        return self.base + urllib.parse.quote(path) + "?" + urllib.parse.urlencode(q)

    def _do(self, method: str, url: str, data: bytes | None = None):
        req = urllib.request.Request(url, data=data, method=method)
        if data is not None:
            req.add_header("Content-Type", "application/octet-stream")
        try:
            resp = _opener.open(req, timeout=self.timeout)
            return resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as e:
            if e.code in (307, 302):
                return e.code, e.headers, b""
            raise WebHDFSError(e.code, e.read().decode(errors="replace")) from None

    def _two_step(self, method: str, url: str, data: bytes):
        status, headers, _ = self._do(method, url)
        if status not in (307, 302):
            raise WebHDFSError(status, "expected a DataNode redirect")
        status, _, body = self._do(method, headers["Location"], data)
        return status, body

    # --- operations -------------------------------------------------------------------------
    def mkdirs(self, path: str, user: str | None = None, permission: str | None = None) -> bool:
        _, _, b = self._do("PUT", self._url(path, "MKDIRS", user, permission=permission))
        return json.loads(b)["boolean"]

    def create(self, path: str, data: bytes, user: str | None = None, overwrite: bool = True) -> None:
        self._two_step("PUT", self._url(path, "CREATE", user, overwrite=overwrite), data)

    def append(self, path: str, data: bytes, user: str | None = None) -> None:
        self._two_step("POST", self._url(path, "APPEND", user), data)

    def open(self, path: str, user: str | None = None) -> bytes:
        status, headers, body = self._do("GET", self._url(path, "OPEN", user))
        if status in (307, 302):
            _, _, body = self._do("GET", headers["Location"])
        return body

    def delete(self, path: str, user: str | None = None, recursive: bool = False) -> bool:
        _, _, b = self._do("DELETE", self._url(path, "DELETE", user, recursive=recursive))
        return json.loads(b)["boolean"]

    def rename(self, src: str, dst: str, user: str | None = None) -> bool:
        _, _, b = self._do("PUT", self._url(src, "RENAME", user, destination=dst))
        return json.loads(b)["boolean"]

    def list(self, path: str, user: str | None = None) -> list[dict]:
        _, _, b = self._do("GET", self._url(path, "LISTSTATUS", user))
        return json.loads(b)["FileStatuses"]["FileStatus"]

    def status(self, path: str, user: str | None = None) -> dict:
        _, _, b = self._do("GET", self._url(path, "GETFILESTATUS", user))
        return json.loads(b)["FileStatus"]

    def chown(self, path: str, owner: str, group: str | None = None) -> None:
        self._do("PUT", self._url(path, "SETOWNER", "hadoop", owner=owner, group=group))

    def chmod(self, path: str, permission: str, user: str = "hadoop") -> None:
        self._do("PUT", self._url(path, "SETPERMISSION", user, permission=permission))

    def wait_ready(self, timeout_s: float = 180.0) -> None:
        t0 = time.time()
        while True:
            try:
                self.status("/")
                return
            except Exception:
                if time.time() - t0 > timeout_s:
                    raise
                time.sleep(2)
