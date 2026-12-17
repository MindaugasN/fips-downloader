"""Publishes the run's log to Nostr relays while it is written, so the website can follow it live.

Each run signs with its own new key, so nobody can update another run.
"""
import socket
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

import nostr

RELAYS = ["wss://relay.damus.io", "wss://nos.lol", "wss://relay.primal.net"]
KIND = 30078  # app data; a relay keeps only the newest version per key and "d" tag


class Live:
    def __init__(self, log: Path, code: str):
        self.log, self.secret = log, nostr.new_key()
        self.npub = nostr.npub(nostr.public_key(self.secret))
        self.tags = [["d", "fips-downloader-run"], ["t", code], ["alt", "Log of a fips-downloader run"]]
        self.lock, self.sent, self.event, self.last = threading.Lock(), None, None, 0
        self.stopping = threading.Event()
        self.has, self.wait = {}, {}  # per relay: the id of the version it has; seconds between updates
        # looked up now: during the download the container's DNS answers only for FIPS names
        self.threads = []
        for url in RELAYS:
            try:
                address = socket.getaddrinfo(urlsplit(url).hostname, 443, type=socket.SOCK_STREAM)[0][4][0]
            except OSError:
                continue
            # one thread per relay, so a slow relay cannot hold up the others
            thread = threading.Thread(target=self._feed, args=(url, address), daemon=True)
            thread.start()
            self.threads.append(thread)

    def _current(self):
        """The newest version of the log, signed."""
        with self.lock:
            text = self.log.read_text() if self.log.exists() else ""
            if text != self.sent:
                # a newer version must have a later created_at, in whole seconds
                self.last = max(int(time.time()), self.last + 1)
                self.event, self.sent = nostr.event(self.secret, KIND, text, self.tags, created=self.last), text
            return self.event

    def _feed(self, url, address):
        relay, self.wait[url], tries = None, 3.0, 0
        while True:
            final = self.stopping.is_set()
            event = self._current()
            if self.has.get(url) != event["id"]:
                try:
                    relay = relay or nostr.Relay(url, timeout=5, address=address)
                    accepted, message = relay.publish(event)
                except (OSError, ValueError):
                    relay, accepted, message = None, False, ""  # a new connection next time
                if accepted:
                    self.has[url] = event["id"]
                elif "rate" in message:
                    self.wait[url] *= 2  # this relay wants fewer updates
            if final:
                tries += 1
                if self.has.get(url) == event["id"] or tries >= 10:  # the complete log matters most
                    break
            self.stopping.wait(self.wait[url]) if not final else time.sleep(3)
        if relay:
            relay.close()

    def finish(self):
        """Sends the final log; returns how many relays have it."""
        self.stopping.set()
        for thread in self.threads:
            thread.join()
        final = self._current()["id"]
        return sum(version == final for version in self.has.values())


if __name__ == "__main__":  # offline check: a relay that rate-limits still gets the final log
    import tempfile

    class FakeRelay:
        calls = 0

        def __init__(self, url, timeout, address):
            self.url = url

        def publish(self, ev):
            FakeRelay.calls += 1
            if "damus" in self.url:
                FakeRelay.damus = getattr(FakeRelay, "damus", 0) + 1
                if FakeRelay.damus < 3:
                    return False, "rate-limited: slow down"
            return True, ""

        def close(self):
            pass

    nostr.Relay = FakeRelay
    log = Path(tempfile.mkdtemp()) / "events.jsonl"
    log.write_text('{"kind": "manifest"}\n')
    socket.getaddrinfo = lambda *args, **kwargs: [(None, None, None, None, ("192.0.2.1", 443))]
    live = Live(log, "test")
    time.sleep(1.2)
    log.write_text(log.read_text() + '{"kind": "done"}\n')
    assert live.finish() == len(RELAYS) and live.wait["wss://relay.damus.io"] > 3
    print("live ok")
