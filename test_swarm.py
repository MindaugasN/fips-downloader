import contextlib
import hashlib
import io
import json
import math
import random
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

import swarm

CONTENT = random.Random(0).randbytes(1024 * 1024)
ROOT = hashlib.sha256(CONTENT).hexdigest()
CHUNK_SIZE = 60_000  # does not divide CONTENT, so the last chunk is short
ALL_CHUNKS = set(range(18))
STALL = 0.2
KINDS = {"manifest", "resume", "chunk_ok", "chunk_bad", "stall", "source_dead", "source_back", "done"}


class MemorySource:
    """In-memory source that can go silent, be slow, or corrupt chunks.

    kill_after: go silent once this many chunks were served; set back to None to revive
    slow: seconds to wait before each chunk
    corrupt: indices of chunks that always come back with wrong bytes
    """

    def __init__(self, name, content=CONTENT, chunk_size=CHUNK_SIZE,
                 kill_after=None, slow=None, corrupt=()):
        self.name = name
        self.content = content
        self.chunk_size = chunk_size
        self.kill_after = kill_after
        self.slow = slow
        self.corrupt = corrupt
        self.served = []  # chunk indices, in the order they were delivered

    def _stall_if_dead(self):
        if self.kill_after is not None and len(self.served) >= self.kill_after:
            time.sleep(STALL)  # a silent socket blocks until its read timeout
            raise TimeoutError(f"{self.name} went silent")

    def manifest(self):
        self._stall_if_dead()
        return swarm.make_manifest(self.content, self.chunk_size)

    def chunk(self, i):
        self._stall_if_dead()
        if self.slow:
            time.sleep(self.slow)
        data = self.content[i * self.chunk_size:(i + 1) * self.chunk_size]
        if i in self.corrupt:
            data = bytes([data[0] ^ 0xFF]) + data[1:]
        self.served.append(i)
        return data


class MemorySourceTest(unittest.TestCase):
    """The scenarios rely on this fixture, so check it misbehaves as asked."""

    def test_serves_content_in_chunks(self):
        source = MemorySource("a")
        self.assertEqual(b"".join(source.chunk(i) for i in range(18)), CONTENT)
        self.assertEqual(source.served, list(range(18)))

    def test_goes_silent_then_revives(self):
        source = MemorySource("a", kill_after=1)
        source.chunk(0)
        with self.assertRaises(TimeoutError):
            source.chunk(1)
        with self.assertRaises(TimeoutError):
            source.manifest()
        source.kill_after = None
        source.chunk(1)
        self.assertEqual(source.served, [0, 1])

    def test_corrupts_only_the_chosen_chunk(self):
        good, bad = MemorySource("a"), MemorySource("b", corrupt={7})
        self.assertEqual(bad.chunk(6), good.chunk(6))
        self.assertNotEqual(bad.chunk(7), good.chunk(7))
        self.assertEqual(len(bad.chunk(7)), CHUNK_SIZE)


class ManifestTest(unittest.TestCase):
    def test_shape(self):
        manifest = swarm.make_manifest(CONTENT, CHUNK_SIZE)
        self.assertEqual(set(manifest), {"size", "chunk_size", "root", "chunks"})
        self.assertEqual(manifest["size"], len(CONTENT))
        self.assertEqual(manifest["chunk_size"], CHUNK_SIZE)
        self.assertEqual(len(manifest["chunks"]), math.ceil(len(CONTENT) / CHUNK_SIZE))
        for digest in [manifest["root"], *manifest["chunks"]]:
            self.assertRegex(digest, r"\A[0-9a-f]{64}\Z")


class FetchTestCase(unittest.TestCase):
    """Gives every fetch test its own output folder and short timeouts."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name) / "out"
        self.part = Path(tmp.name) / "out.part"
        self.done_json = Path(tmp.name) / "out.part.done.json"
        self.events_path = Path(tmp.name) / "events.jsonl"

    def fetch(self, *sources):
        return swarm.fetch(ROOT, sources, self.out, events_path=self.events_path,
                           reprobe=0.3, all_dead=1.0)

    def assert_complete(self, events):
        self.assertEqual(hashlib.sha256(self.out.read_bytes()).hexdigest(), ROOT)
        self.assertEqual(events[-1]["kind"], "done")
        self.assertFalse(self.part.exists())
        self.assertFalse(self.done_json.exists())

    def interrupted_fetch(self):
        """Run a fetch whose sources all go silent; return the chunks it got."""
        a, b = MemorySource("a", kill_after=5), MemorySource("b", kill_after=5)
        with self.assertRaises(swarm.FetchError):
            self.fetch(a, b)
        return a.served + b.served


def pick(events, kind, source):
    return [e for e in events if e["kind"] == kind and e["source"] == source]


class EventTest(FetchTestCase):
    def test_shape(self):
        returned = self.fetch(MemorySource("a"), MemorySource("b"))
        logged = [json.loads(line) for line in self.events_path.read_text().splitlines()]
        self.assertTrue(logged)
        self.assertEqual(logged, returned)
        for event in logged:
            self.assertEqual(set(event), {"t", "kind", "chunk", "source", "detail"})
            self.assertIsInstance(event["t"], (int, float))
            self.assertIn(event["kind"], KINDS)
        self.assertEqual(pick(logged, "manifest", "a")[0]["detail"], "18 chunks")


class ScenarioTest(FetchTestCase):
    def test_two_healthy_sources_share_the_work(self):
        events = self.fetch(MemorySource("a", slow=0.01), MemorySource("b", slow=0.01))
        self.assert_complete(events)
        from_a, from_b = pick(events, "chunk_ok", "a"), pick(events, "chunk_ok", "b")
        self.assertTrue(from_a)
        self.assertTrue(from_b)
        self.assertEqual(sorted(e["chunk"] for e in from_a + from_b), sorted(ALL_CHUNKS))

    def test_1_source_stops_mid_transfer(self):
        events = self.fetch(MemorySource("a", kill_after=5, slow=0.01),
                            MemorySource("b", slow=0.01))
        self.assert_complete(events)
        stall = pick(events, "stall", "a")[0]
        last_ok = pick(events, "chunk_ok", "a")[-1]
        self.assertLess(stall["t"] - last_ok["t"], STALL + 0.3)
        self.assertTrue(pick(events, "source_dead", "a"))
        after = events[events.index(stall):]
        self.assertIn(stall["chunk"], [e["chunk"] for e in pick(after, "chunk_ok", "b")])

    def test_2_corrupted_chunk_is_fetched_from_another_source(self):
        # b is much slower, so a is the one that reaches chunk 7 first
        events = self.fetch(MemorySource("a", corrupt={7}), MemorySource("b", slow=0.1))
        self.assert_complete(events)
        self.assertEqual([e["chunk"] for e in pick(events, "chunk_bad", "a")], [7])
        self.assertIn(7, [e["chunk"] for e in pick(events, "chunk_ok", "b")])
        self.assertFalse(pick(events, "source_dead", "a"))

    def test_2_three_bad_chunks_drop_the_source_for_good(self):
        a = MemorySource("a", corrupt=ALL_CHUNKS)
        # b needs longer than the re-probe interval, so a wrongly revived a would show
        events = self.fetch(a, MemorySource("b", slow=0.04))
        self.assert_complete(events)
        self.assertEqual(len(a.served), 3)
        self.assertEqual(len(pick(events, "chunk_bad", "a")), 3)
        self.assertEqual(len(pick(events, "source_dead", "a")), 1)
        self.assertFalse(pick(events, "source_back", "a"))

    def test_3_restart_fetches_only_missing_chunks(self):
        done = self.interrupted_fetch()
        a, b = MemorySource("a"), MemorySource("b")
        events = self.fetch(a, b)
        self.assert_complete(events)
        self.assertEqual(sorted(a.served + b.served), sorted(ALL_CHUNKS - set(done)))
        resumed = [e for e in events if e["kind"] == "resume"]
        self.assertEqual([e["detail"] for e in resumed], [f"{len(done)} of 18 chunks kept"])

    def test_3_restart_refetches_a_torn_chunk(self):
        done = self.interrupted_fetch()
        torn = done[0]
        with self.part.open("r+b") as f:
            f.seek(torn * CHUNK_SIZE)
            f.write(bytes(100))
        a, b = MemorySource("a"), MemorySource("b")
        self.assert_complete(self.fetch(a, b))
        self.assertEqual(sorted(a.served + b.served), sorted(ALL_CHUNKS - set(done) | {torn}))

    def test_4_dead_source_comes_back(self):
        a = MemorySource("a", kill_after=3, slow=0.01)
        revive = threading.Timer(0.4, setattr, (a, "kill_after", None))
        revive.start()
        self.addCleanup(revive.join)
        events = self.fetch(a, MemorySource("b", slow=0.1))
        self.assert_complete(events)
        self.assertTrue(pick(events, "source_dead", "a"))
        back = pick(events, "source_back", "a")[0]
        self.assertTrue(pick(events[events.index(back):], "chunk_ok", "a"))

    def test_6_every_source_is_gone(self):
        start = time.monotonic()
        self.interrupted_fetch()
        self.assertLess(time.monotonic() - start, 2.0)
        self.assertTrue(self.part.exists())
        self.assertTrue(self.done_json.exists())
        self.assertFalse(self.out.exists())

    def test_7_source_with_a_different_file_is_excluded(self):
        c = MemorySource("c", content=random.Random(1).randbytes(len(CONTENT)))
        events = self.fetch(MemorySource("a"), MemorySource("b"), c)
        self.assert_complete(events)
        self.assertEqual(c.served, [])
        self.assertTrue(pick(events, "source_dead", "c")[0]["detail"])

    def test_7_conflicting_chunk_lists_abort(self):
        class LyingSource(MemorySource):
            def manifest(self):
                manifest = super().manifest()
                return {**manifest, "chunks": ["0" * 64, *manifest["chunks"][1:]]}

        a, b = MemorySource("a"), LyingSource("b")
        with self.assertRaises(swarm.FetchError):
            self.fetch(a, b)
        self.assertEqual(a.served + b.served, [])
        self.assertFalse(self.out.exists())

    def test_complete_output_is_verified_not_fetched(self):
        self.out.write_bytes(CONTENT)
        a = MemorySource("a")
        self.assert_complete(self.fetch(a))
        self.assertEqual(a.served, [])

    def test_every_source_dropped_fails_without_waiting(self):
        start = time.monotonic()
        with self.assertRaises(swarm.FetchError):
            self.fetch(MemorySource("a", corrupt=ALL_CHUNKS))
        self.assertLess(time.monotonic() - start, 0.5)

    def test_existing_output_with_other_content_is_not_overwritten(self):
        self.out.write_bytes(b"something else")
        with self.assertRaises(swarm.FetchError):
            self.fetch(MemorySource("a"))
        self.assertEqual(self.out.read_bytes(), b"something else")

    def test_malformed_manifests_are_excluded(self):
        good = swarm.make_manifest(CONTENT, CHUNK_SIZE)
        for broken in (None, [], {}, {**good, "chunk_size": 0}, {**good, "size": "1"},
                       {**good, "chunks": good["chunks"][:-1]}):
            with self.subTest(str(broken)[:40]):
                self.out.unlink(missing_ok=True)
                c = MemorySource("c")
                c.manifest = lambda: broken
                events = self.fetch(MemorySource("a"), c)
                self.assert_complete(events)
                self.assertEqual(c.served, [])
                self.assertTrue(pick(events, "source_dead", "c"))


class HttpTest(FetchTestCase):
    """The real HTTP path, on localhost."""

    def serve(self, rate=0):
        path = self.out.with_name("original")
        path.write_bytes(CONTENT)
        server = swarm.make_server(path, 0, "127.0.0.1", CHUNK_SIZE, rate)
        threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_port}"

    def answer(self, response, close=True):
        """A broken server: sends `response` to its one client, then closes or hangs."""
        listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(listener.close)

        def run():
            conn, _ = listener.accept()
            conn.recv(65536)
            conn.sendall(response)
            if close:
                conn.close()
            else:
                self.addCleanup(conn.close)

        threading.Thread(target=run, daemon=True).start()
        source = swarm.HttpSource("x", f"http://127.0.0.1:{listener.getsockname()[1]}", STALL)
        source.size, source.chunk_size = len(CONTENT), CHUNK_SIZE
        return source

    def get(self, url, range_header=None):
        headers = {"Range": range_header} if range_header else {}
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers)) as response:
            return response.status, response.headers, response.read()

    def test_fetch_over_http(self):
        events = self.fetch(swarm.HttpSource("a", self.serve(), STALL),
                            swarm.HttpSource("b", self.serve(), STALL))
        self.assert_complete(events)

    def test_ranges(self):
        url = self.serve() + "/content"
        status, headers, body = self.get(url, "bytes=10-19")
        self.assertEqual((status, body), (206, CONTENT[10:20]))
        self.assertEqual(headers["Content-Range"], f"bytes 10-19/{len(CONTENT)}")
        self.assertEqual(self.get(url, "bytes=1048570-9999999")[2], CONTENT[1048570:])
        status, _, body = self.get(url)
        self.assertEqual((status, body), (200, CONTENT))
        with self.assertRaises(urllib.error.HTTPError) as caught:
            self.get(url, f"bytes={len(CONTENT)}-")
        self.assertEqual(caught.exception.code, 416)
        caught.exception.close()

    def test_rate_limit(self):
        url = self.serve(rate=500_000) + "/content"
        start = time.monotonic()
        self.assertEqual(self.get(url, "bytes=0-99999")[2], CONTENT[:100_000])
        self.assertGreater(time.monotonic() - start, 0.15)  # 0.2 s at this rate

    def test_silent_source_times_out(self):
        with self.assertRaises(TimeoutError):
            self.answer(b"", close=False).chunk(0)
        half = b"HTTP/1.1 206 OK\r\nContent-Length: %d\r\n\r\nhalf" % CHUNK_SIZE
        with self.assertRaises(TimeoutError):
            self.answer(half, close=False).chunk(0)

    def test_connection_cut_mid_chunk_is_not_a_bad_chunk(self):
        half = b"HTTP/1.1 206 OK\r\nContent-Length: %d\r\n\r\nhalf" % CHUNK_SIZE
        with self.assertRaises(ConnectionError):
            self.answer(half).chunk(0)

    def test_wrong_status_or_length_is_a_bad_chunk(self):
        for response in (b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n" % CHUNK_SIZE,
                         b"HTTP/1.1 404 Nope\r\nContent-Length: 0\r\n\r\n",
                         b"HTTP/1.1 206 OK\r\nContent-Length: 4\r\n\r\nhalf"):
            with self.subTest(response[:16]):
                self.assertEqual(self.answer(response).chunk(0), b"")

    def test_command_line(self):
        argv = ["fetch", "--root", ROOT, "--out", str(self.out), "--events", str(self.events_path)]
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(swarm.main([*argv, "--source", f"source-a={self.serve()}"]), 0)
            self.assertEqual(self.out.read_bytes(), CONTENT)
            self.assertNotIn("127.0.0.1", self.events_path.read_text())
            self.out.write_bytes(b"something else")
            self.assertEqual(swarm.main([*argv, "--source", f"source-a={self.serve()}"]), 1)
            for bad in (["--source", "http://no-label"],
                        ["--source", "a=http://x", "--source", "a=http://y"]):
                with self.assertRaises(SystemExit):
                    swarm.main([*argv, *bad])


if __name__ == "__main__":
    unittest.main()
