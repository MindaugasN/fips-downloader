# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Download one file from several FIPS nodes at once, verified chunk by chunk."""

import argparse
import hashlib
import json
import math
import os
import re
import socket
import socketserver
import sys
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

if sys.version_info < (3, 11):  # hashlib.file_digest
    sys.exit("swarm.py needs Python 3.11 or newer. With uv installed: uv run swarm.py ...")

MAX_BAD_CHUNKS = 3
MAX_MANIFEST_BYTES = 16 * 1024 * 1024


class FetchError(Exception):
    """The fetch stopped without a verified file; partial state is kept for a resume."""


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def make_manifest(content, chunk_size):
    """Describe `content`: size, chunk_size, root and the sha256 of every chunk."""
    chunks = [content[i:i + chunk_size] for i in range(0, len(content), chunk_size)]
    return {
        "size": len(content),
        "chunk_size": chunk_size,
        "root": sha256(content),
        "chunks": [sha256(chunk) for chunk in chunks],
    }


def fetch(root, sources, out_path, *, events_path=None, reprobe=10.0, all_dead=60.0,
          progress=False):
    """Download the content whose sha256 is `root` from `sources` into `out_path`.

    Returns the list of events. With `events_path`, each event is also appended there
    as one JSON line the moment it happens. Raises FetchError if it cannot finish.

    A source has a `name`, `manifest()` and `chunk(i)`; both calls raise OSError
    (TimeoutError included) when the source stalls or cannot be reached.
    """
    return _Fetch(root, sources, Path(out_path), events_path, reprobe, all_dead, progress).run()


class _Fetch:
    """One fetch: a worker thread per source, all state guarded by `self.cond`."""

    def __init__(self, root, sources, out, events_path, reprobe, all_dead, progress):
        self.root, self.sources, self.out = root, sources, out
        self.reprobe, self.all_dead, self.progress = reprobe, all_dead, progress
        self.part_path = out.with_name(out.name + ".part")
        self.done_path = out.with_name(out.name + ".part.done.json")
        self.log = open(events_path, "a") if events_path else None
        self.events = []
        self.cond = threading.Condition()
        self.manifest = None       # set by the first source that serves our root
        self.part = None
        self.todo = []
        self.done = set()
        self.rejected = {}         # chunk -> names of sources that sent bad bytes for it
        self.alive = set()         # names of sources taking chunks
        self.unprobed = len(sources)
        self.working = len(sources)
        self.error = None
        self.over = False

    def run(self):
        try:
            with self.cond:
                if self.out.exists():
                    if self._hash_file(self.out) != self.root:
                        raise FetchError(f"{self.out} already exists with different content")
                    self.done_path.unlink(missing_ok=True)
                    self._emit("done", detail="already complete")
                    return self.events
                self.last_delivery = time.monotonic()
                for source in self.sources:
                    threading.Thread(target=self._work, args=(source,), daemon=True).start()
                self._wait_until_complete()
                self._finish()
                return self.events
        finally:
            with self.cond:
                self.over = True
                self.cond.notify_all()
                for f in (self.part, self.log):
                    if f:
                        f.close()

    def _wait_until_complete(self):
        while True:
            if self.error:
                raise self.error
            if self.manifest and len(self.done) == len(self.manifest["chunks"]):
                return
            if not self.working:
                raise FetchError("every source was dropped")
            # ponytail: only whole chunks count as delivery, so a link slower than
            # chunk_size / all_dead gives up; count bytes in the source if that matters
            left = self.last_delivery + self.all_dead - time.monotonic()
            if left <= 0:
                raise FetchError(f"no source delivered anything for {self.all_dead:g} s")
            self.cond.wait(left)

    def _finish(self):
        self.part.close()
        if self._hash_file(self.part_path) != self.root:
            raise FetchError("every chunk matched the manifest but the file does not match the root")
        os.replace(self.part_path, self.out)
        self.done_path.unlink(missing_ok=True)
        self._emit("done", detail=self.root)

    def _work(self, source):
        try:
            self._serve_from(source)
        except Exception as e:  # a bug in a worker must fail the fetch, not hang it
            with self.cond:
                self.error = self.error or e
        finally:
            with self.cond:
                self.working -= 1
                self.alive.discard(source.name)
                self.cond.notify_all()

    def _serve_from(self, source):
        bad = 0
        probed = was_dead = False
        while True:
            try:
                manifest, reason = source.manifest(), None
            except OSError as e:
                manifest, reason = None, type(e).__name__  # str(e) could leak an address
            with self.cond:
                if not probed:
                    probed = True
                    self.unprobed -= 1
                    self.cond.notify_all()
                if self.over or self.error:
                    return
                if manifest is None:
                    if not was_dead:
                        was_dead = True
                        self._emit("source_dead", source, detail=reason)
                    if self.cond.wait_for(lambda: self.over, self.reprobe):
                        return
                    continue
                if not self._admit(source, manifest):
                    return
                self._emit("source_back" if was_dead else "manifest", source,
                           detail=f"{len(manifest['chunks'])} chunks")
                self.alive.add(source.name)
                # compare every reachable manifest before the first chunk is fetched
                self.cond.wait_for(lambda: self.over or self.error or not self.unprobed)

            while (i := self._take(source)) is not None:
                try:
                    data = source.chunk(i)
                except OSError as e:
                    with self.cond:
                        if self.over:
                            return
                        self._emit("stall", source, i, type(e).__name__)
                        self._emit("source_dead", source, detail="stalled")
                        self._give_back(i)
                        self.alive.discard(source.name)
                        was_dead = True
                        if self.cond.wait_for(lambda: self.over, self.reprobe):
                            return
                    break
                with self.cond:
                    if self.over:
                        return
                    self.last_delivery = time.monotonic()
                    if sha256(data) == self.manifest["chunks"][i]:
                        self._store(source, i, data)
                        continue
                    bad += 1
                    self._emit("chunk_bad", source, i)
                    self.rejected.setdefault(i, set()).add(source.name)
                    self._give_back(i)
                    if bad == MAX_BAD_CHUNKS:
                        self._emit("source_dead", source, detail=f"{bad} bad chunks")
                        return
            else:
                return

    def _admit(self, source, manifest):
        """Accept a manifest for our root; return False if the source is unusable."""
        if not _well_formed(manifest):
            self._emit("source_dead", source, detail="malformed manifest")
            return False
        if manifest["root"] != self.root:
            self._emit("source_dead", source, detail="serves a different file")
            return False
        if self.manifest is None:
            self.manifest = manifest
            self._resume()
        elif manifest != self.manifest:
            self.error = FetchError("sources agree on the root but not on the chunk list")
            self.cond.notify_all()
            return False
        return True

    def _resume(self):
        """Open the partial file and keep only the chunks whose bytes still match."""
        try:
            claimed = set(json.loads(self.done_path.read_text()))
        except (FileNotFoundError, ValueError, TypeError):
            claimed = set()
        self.part = open(self.part_path, "r+b" if self.part_path.exists() else "w+b")
        self.part.truncate(self.manifest["size"])
        size = self.manifest["chunk_size"]
        for i, digest in enumerate(self.manifest["chunks"]):
            if i in claimed:
                self.part.seek(i * size)
                if sha256(self.part.read(size)) == digest:
                    self.done.add(i)
                    continue
            self.todo.append(i)
        if claimed:
            self._emit("resume", detail=f"{len(self.done)} of {len(self.manifest['chunks'])} chunks kept")
        self.cond.notify_all()

    def _take(self, source):
        """Wait for a chunk this source should fetch; None when the fetch is over."""
        with self.cond:
            while not (self.over or self.error):
                for i in self.todo:
                    # a chunk this source got wrong goes to another one, if any is alive
                    rejected = self.rejected.get(i, set())
                    if source.name not in rejected or not self.alive - rejected:
                        self.todo.remove(i)
                        return i
                self.cond.wait()

    def _give_back(self, i):
        self.todo.insert(0, i)
        self.cond.notify_all()

    def _store(self, source, i, data):
        self.part.seek(i * self.manifest["chunk_size"])
        self.part.write(data)
        self.part.flush()
        self.done.add(i)
        tmp = self.done_path.with_name(self.done_path.name + ".tmp")
        tmp.write_text(json.dumps(sorted(self.done)))
        os.replace(tmp, self.done_path)  # never leaves a half-written list behind
        self._emit("chunk_ok", source, i)
        self.cond.notify_all()

    def _emit(self, kind, source=None, chunk=None, detail=None):
        event = {"t": round(time.time(), 3), "kind": kind, "chunk": chunk,
                 "source": source and source.name, "detail": detail}
        self.events.append(event)
        if self.log:
            self.log.write(json.dumps(event) + "\n")
            self.log.flush()
        if self.progress:
            total = len(self.manifest["chunks"]) if self.manifest else "?"
            print(f"\r\x1b[K{len(self.done)}/{total} chunks  {kind} {event['source'] or ''}",
                  end="\n" if kind == "done" else "", file=sys.stderr, flush=True)

    @staticmethod
    def _hash_file(path):
        with open(path, "rb") as f:
            return hashlib.file_digest(f, "sha256").hexdigest()


def _well_formed(manifest):
    """A manifest comes from an untrusted source: check it before using its numbers."""
    try:
        size, chunk_size = manifest["size"], manifest["chunk_size"]
        return (type(size) is int and type(chunk_size) is int and size >= 0 and chunk_size > 0
                and type(manifest["chunks"]) is list
                and len(manifest["chunks"]) == math.ceil(size / chunk_size)
                and isinstance(manifest["root"], str))
    except (KeyError, TypeError):
        return False


class HttpSource:
    """A source reached over HTTP. `name` is the only thing about it that gets logged."""

    # no proxy: a proxy cannot reach the mesh
    _opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def __init__(self, name, base_url, stall=3.0):
        self.name = name
        self.base_url = base_url.rstrip("/")
        self.stall = stall  # seconds without a single byte
        self.size = self.chunk_size = None

    def manifest(self):
        with self._open("/manifest") as response:
            body = self._read(response, MAX_MANIFEST_BYTES)
        try:
            manifest = json.loads(body)
            self.size, self.chunk_size = manifest["size"], manifest["chunk_size"]
        except (ValueError, KeyError, TypeError):
            return None  # rejected as malformed
        return manifest

    def chunk(self, i):
        start = i * self.chunk_size
        end = min(start + self.chunk_size, self.size)
        try:
            response = self._open("/content", {"Range": f"bytes={start}-{end - 1}"})
        except urllib.error.HTTPError as e:
            e.close()
            return b""  # it answered, but wrongly: a bad chunk, not a stall
        with response:
            if response.status != 206 or response.headers["Content-Length"] != str(end - start):
                return b""
            data = self._read(response, end - start)
        if len(data) < end - start:
            raise ConnectionError("connection closed mid-chunk")
        return data

    def _open(self, path, headers={}):
        request = urllib.request.Request(self.base_url + path, headers=headers)
        try:
            return self._opener.open(request, timeout=self.stall)
        except urllib.error.HTTPError:
            raise
        except urllib.error.URLError as e:
            raise e.reason if isinstance(e.reason, OSError) else e
        except HTTPException as e:
            raise ConnectionError("invalid HTTP response") from e

    @staticmethod
    def _read(response, limit):
        try:
            return response.read(limit)
        except HTTPException as e:
            raise ConnectionError("connection closed early") from e


class _Server(ThreadingHTTPServer):
    def __init__(self, address, handler):
        self.address_family = socket.AF_INET6 if ":" in address[0] else socket.AF_INET
        super().__init__(address, handler)

    def server_bind(self):
        if self.address_family == socket.AF_INET6:
            self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        # skip HTTPServer.server_bind: it does a reverse DNS lookup that can hang
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


def make_server(path, port, bind, chunk_size, rate=0):
    """An HTTP server for the manifest and byte ranges of `path`; not yet running.

    `rate` caps each response at that many bytes per second; 0 means no cap.
    """
    content = Path(path).read_bytes()
    manifest = json.dumps(make_manifest(content, chunk_size)).encode()

    class Handler(BaseHTTPRequestHandler):
        timeout = 30

        def do_GET(self):
            if self.path == "/manifest":
                self._reply(200, manifest, {"Content-Type": "application/json"})
            elif self.path == "/content":
                self._content()
            else:
                self.send_error(404)

        def _content(self):
            # anything but a single "a-b" range is ignored, as RFC 9110 allows
            match = re.fullmatch(r"bytes=([0-9]{1,18})-([0-9]{0,18})", self.headers["Range"] or "")
            if not match:
                return self._reply(200, content, {"Accept-Ranges": "bytes"})
            size = len(content)
            start = int(match[1])
            end = min(int(match[2] or size), size - 1)
            if start > end:
                return self._reply(416, b"", {"Content-Range": f"bytes */{size}"})
            self._reply(206, content[start:end + 1],
                        {"Content-Range": f"bytes {start}-{end}/{size}"})

        def _reply(self, status, body, headers):
            self.send_response(status)
            for name, value in {"Content-Length": len(body), **headers}.items():
                self.send_header(name, str(value))
            self.end_headers()
            step = max(1, rate // 10) if rate else max(1, len(body))
            for i in range(0, len(body), step):
                piece = body[i:i + step]
                if rate:
                    time.sleep(len(piece) / rate)
                self.wfile.write(piece)

        def log_message(self, *args):
            pass  # would print client addresses

    return _Server((bind, port), Handler)


def selftest():
    """Run the test suite; return True if every test passed."""
    suite = unittest.defaultTestLoader.loadTestsFromName("test_swarm")
    return unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful()


def _root(text):
    if not re.fullmatch(r"[0-9a-f]{64}", text.lower()):
        raise argparse.ArgumentTypeError("expected a sha256 as 64 hex characters")
    return text.lower()


def _source(text):
    match = re.fullmatch(r"([\w-]+)=(https?://.+)", text)
    if not match:
        raise argparse.ArgumentTypeError("expected LABEL=http://HOST:PORT")
    return match[1], match[2]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)

    p = modes.add_parser("serve", help="serve a file to fetchers")
    p.add_argument("--file", required=True)
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--bind", default="::")
    p.add_argument("--chunk-size", type=int, default=256 * 1024)
    p.add_argument("--rate", type=int, default=0, help="cap in bytes per second, 0 for none")

    p = modes.add_parser("fetch", help="download a file from several sources")
    p.add_argument("--root", type=_root, required=True, help="sha256 of the file")
    p.add_argument("--source", type=_source, action="append", required=True,
                   metavar="LABEL=URL", help="repeat per source; only the label is logged")
    p.add_argument("--out", required=True)
    p.add_argument("--events", help="append events to this JSONL file")
    p.add_argument("--stall", type=float, default=3.0, help="seconds without a byte")
    p.add_argument("--reprobe", type=float, default=10.0, help="seconds between re-probes")
    p.add_argument("--all-dead", type=float, default=60.0, help="seconds before giving up")

    modes.add_parser("selftest", help="run the tests")
    args = parser.parse_args(argv)

    if args.mode == "selftest":
        return 0 if selftest() else 1
    if args.mode == "serve":
        if args.chunk_size <= 0:
            parser.error("--chunk-size must be positive")
        if args.rate < 0:
            parser.error("--rate must not be negative")
        with make_server(args.file, args.port, args.bind, args.chunk_size, args.rate) as server:
            print(f"serving {args.file} on port {server.server_port}", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                return 0

    labels = [label for label, _ in args.source]
    if len(set(labels)) < len(labels):
        parser.error("every --source needs its own label")
    sources = [HttpSource(label, url, args.stall) for label, url in args.source]
    try:
        fetch(args.root, sources, args.out, events_path=args.events, reprobe=args.reprobe,
              all_dead=args.all_dead, progress=True)
    except FetchError as e:
        print(f"\nfetch failed: {e}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("\ninterrupted; run the same command to resume", file=sys.stderr)
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
