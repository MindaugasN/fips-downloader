"""The guided run, inside the fetcher's container: fetch, watch, listen, check.

Fetches a file from three FIPS nodes, one lying and one killed mid-transfer.
"""
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from live import Live

ROOT = "30666a178bbf95e04642d889fa7defabd5d0f97704015f60ee33e975d9f48880"
SOURCES = ["source-a", "source-b", "source-c", "source-d"]
HONEST = ["source-a", "source-b", "source-d"]  # source-c lies
STOP_BY = 40  # of 73 chunks: if nobody has stopped a source by then, the demo does
INTERRUPT_AT = 55  # the download itself is cut off here, then resumed
CODE = "seeyouinmadeira"  # in the README; runs with it are shown on the website
OUT, SIGNALS, RESOLV = Path("/out"), Path("/signals"), Path("/etc/resolv.conf")
SITE = "https://npub10quzgv528n0kxtj54w9p5mth7s33nsrfl6yc6gda7mp5mt679alqrj6h8e.nsite.lol"


def title(text):
    print(f"\n\033[1m{text}\033[0m", flush=True)


def pause(text):
    if sys.stdin.isatty():
        input(f"\n{text} ")


def retry(action, what):
    for _ in range(60):
        try:
            return action()
        except (OSError, subprocess.CalledProcessError):
            time.sleep(0.5)
    sys.exit(f"gave up on: {what}")


def get(url):
    return urllib.request.urlopen(url, timeout=3).read()


def kill(source):
    try:
        (SIGNALS / f"{source}.kill").touch()
    except OSError:
        pass  # no sources to stop, as when the demo ends before starting them


def connect(source, address):
    npub = retry((SIGNALS / f"{source}.pub").read_text, f"{source}'s key").strip()
    retry(lambda: subprocess.run(["fipsctl", "connect", npub, f"{address}:2121", "udp"],
                                 check=True, capture_output=True), f"connecting to {source}")
    url = f"http://{npub}.fips:8000"
    retry(lambda: get(f"{url}/manifest"), f"reaching {source} over FIPS")
    print(f"  {source}  {url}", flush=True)
    return url


def download(urls):
    command = [sys.executable, "/srv/swarm.py", "fetch", "--root", ROOT,
               *(f"--source={name}={url}" for name, url in urls.items()),
               "--out", OUT / "episode.m4a", "--events", OUT / "events.jsonl"]
    log = OUT / "events.jsonl"
    fetch, stopped, interrupted = subprocess.Popen(command), False, False
    while fetch.poll() is None:
        time.sleep(0.1)
        text = log.read_text() if log.exists() else ""
        events = [json.loads(line) for line in text[:text.rfind("\n") + 1].splitlines()]  # skip a half-written line
        have = sum(e["kind"] == "chunk_ok" for e in events)
        gone = {e["source"] for e in events if e["kind"] == "source_dead"}
        stopped = stopped or bool(gone & set(HONEST))  # someone stopped one, or it died by itself
        if have >= STOP_BY and not stopped:
            victim = next(name for name in HONEST if name not in gone)
            print(f"\nNobody stopped a source, so the demo stops {victim} now.", flush=True)
            kill(victim)
            stopped = True
        if have >= INTERRUPT_AT and not interrupted:
            fetch.kill()  # as if the downloader crashed
            fetch.wait()
            print(f"\nThe download is cut off at {have} of 73 chunks, as if it crashed.\n"
                  "Starting it again in 3 seconds: it keeps the chunks it has and fetches only the rest.", flush=True)
            time.sleep(3)
            fetch, interrupted = subprocess.Popen(command), True
    if fetch.returncode:
        sys.exit("the fetch failed")


def check(command):
    print(f"\n  $ {command}")
    pause("Press Enter to run it.")
    # pipefail: a broken download must not pass as a hash
    if subprocess.run(["bash", "-o", "pipefail", "-c", command], cwd="/").returncode:
        print("That command failed, so ignore any hash above. Try it again later.")


def own_files():
    """Give the files to whoever owns the folder, not to root."""
    owner = OUT.stat()
    for path in OUT.iterdir():
        os.chown(path, owner.st_uid, owner.st_gid)


def main():
    title("A download that outlives its source")
    print("""This downloads one podcast episode (19 MB) from four FIPS nodes at once.
  source-a, source-b, source-d  are honest; one of them will be stopped partway through
  source-c                      lies: it flips one bit in every chunk
The file will be saved as out/episode.m4a, in the folder you started this from.""")

    code = os.environ.get("CODE", "")
    if not sys.stdin.isatty() and code.strip().lower() != CODE:
        sys.exit("Give the code from the README: CODE=... docker compose run --rm -T demo")
    while code.strip().lower() != CODE:
        if code.strip():
            print("That is not the code. It is in the README.")
        code = input("\nYour run is shown live on the website. Enter the code from the README: ")
    live = Live(OUT / "events.jsonl", CODE)
    print(f"Your run will be published as {live.npub}")

    title("1. Connecting five FIPS nodes")
    for name in ("episode.m4a", "episode.m4a.part", "episode.m4a.part.done.json", "events.jsonl", "publisher.m4a"):
        (OUT / name).unlink(missing_ok=True)
    subprocess.Popen(["fips", "--config", "/etc/fips/fips.yaml"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    addresses = {name: socket.gethostbyname(name) for name in SOURCES}
    internet = RESOLV.read_text()
    RESOLV.write_text("nameserver ::1\n")  # FIPS answers for <npub>.fips
    urls = {name: connect(name, address) for name, address in addresses.items()}

    title("2. Downloading")
    print(f"Watch it live on the website:\n  {SITE}/#run={live.npub}")
    print("""
While it downloads, stop any source yourself. In another terminal, in this folder, run:
  docker compose kill source-b
(or source-a, source-d, source-c). If nobody does by chunk 40, the demo stops one.
Later the download itself is cut off and resumed, to show it keeps what it has.""")
    pause("Press Enter to start the download.")
    download(urls)
    RESOLV.write_text(internet)
    took = live.finish()
    print(f"\nPublished the full log to {took} of 3 relays." if took else "\nCould not reach the relays.")
    own_files()

    title("3. Listen")
    print("The episode is saved as out/episode.m4a. Open it with any audio player.")
    pause("Have a listen, then press Enter to check the file.")

    title("4. Don't trust, verify")
    print("""Neither this program nor the page is proof. These are ordinary commands, so
compare the hashes yourself.

The file you just downloaded:""")
    check("sha256sum out/episode.m4a")
    print("\nThe hash the publisher lists in the podcast feed:")
    check(r"curl -sf -m 30 https://soveng.com/dialogues.xml | grep -o '[0-9a-f]*\.m4a' | grep 30666a17")
    print("\nThe publisher's own copy, downloaded from them (19 MB).\n"
          "If the download goes silent for 10 seconds, it starts again:")
    check(f"curl -f# -y 10 --retry 5 -o out/publisher.m4a https://haven.dergigi.com/{ROOT}.m4a && sha256sum out/publisher.m4a")
    own_files()
    print("""
If the three hashes are the same, your file is the publisher's file, bit for bit.

Don't trust this container either? Hash the file on your own system, in another terminal:
  macOS       shasum -a 256 out/episode.m4a
  Linux       sha256sum out/episode.m4a
  PowerShell  Get-FileHash out/episode.m4a

The publisher also signed a Nostr post with this hash; the README links to it.""")
    pause("Press Enter to finish. Your file stays in out/.")


for number in (signal.SIGTERM, signal.SIGHUP):
    signal.signal(number, lambda *_: sys.exit(1))
try:
    main()
except (KeyboardInterrupt, EOFError):
    print("\nStopped.")
finally:
    for source in SOURCES:
        kill(source)
