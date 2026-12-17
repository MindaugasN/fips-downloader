# fips-downloader

Downloads one file from several [FIPS](https://github.com/jmcorgan/fips) nodes at once, survives a node dying
mid-transfer, and proves the result is byte-identical to the original.

## Run it

You need [Docker](https://docs.docker.com/get-started/get-docker/) with Compose, on macOS, Linux or Windows, on an Intel
or ARM machine. Everything runs in containers.

```
git clone https://github.com/MindaugasN/fips-downloader
cd fips-downloader
docker compose run --build --rm demo
```

When it asks for a code, enter **`seeyouinmadeira`**. Your run is then published while it happens, and the terminal
gives you a link to watch it on [the website](https://npub10quzgv528n0kxtj54w9p5mth7s33nsrfl6yc6gda7mp5mt679alqrj6h8e.nsite.lol).
Press Enter without a code to keep the run on your machine.

It walks you through the run and waits for Enter at each step:

1. It starts five FIPS nodes, one per container. The first time, this builds the images and downloads about 100 MB.
2. It downloads the episode, in about 40 seconds. **Stop a source yourself** while it runs, from another terminal in
   the same folder: `docker compose kill source-b` (or `source-a`, `source-d`).
3. It saves the episode as `out/episode.m4a`, for any audio player.
4. It shows you three commands that check the file against its publisher, and runs each one when you press Enter.

Afterwards, `docker compose down -v` removes the stopped containers. Your file stays in `out/`.

## What you will see

Five FIPS nodes, each with a throwaway key: one fetcher, and four sources serving the same podcast episode. Three are
honest; `source-c` lies.

| | What happens | What the fetcher does |
|---|---|---|
| **Choosing sources** | `source-c` shows the right manifest but flips one bit in every chunk | drops it after 3 bad chunks; a free source always takes the next missing chunk |
| **Detecting a stall** | you stop a source; if nobody has by chunk 40, the demo stops one | notices after 3 s without a byte and gives its chunk to another source |
| **Resuming** | at chunk 55 the downloader itself is killed, as if it crashed | started again, it checks the chunks on disk and fetches only the rest |
| **Proving integrity** | bad chunks arrive | rejects each by its hash, fetches it again, then checks the whole file |

Each source is capped at 300 kB/s, so there is time to stop one by hand.

## The website

[The website](https://npub10quzgv528n0kxtj54w9p5mth7s33nsrfl6yc6gda7mp5mt679alqrj6h8e.nsite.lol) is a static page on
Nostr (an nsite). A run given the code makes a key of its own and publishes its log to three Nostr relays while it runs;
the page lists those runs, follows one live, and checks every signature in your browser before showing it. It shows
the run's final hash next to the publisher's, and plays the publisher's copy of the episode, which is stored under
that hash. The page only shows what each run reports about itself: your own run is the evidence.

## Don't trust, verify

The right hash does not come from this repo. It comes from the podcast's publisher:

- Their Nostr account [signed a post](https://njump.to/nevent1qqs8rqtvclt6cd3gnxfm75jh9laeszrtpyju9gklclf4jz7xc5rurvgpzamhxue69uhksctkv4hzuer9wfnkjemf9e3k7mgpz4mhxue69uhhwmm59ejx2un8d9nkjtnrdaksz9nhwden5te0wfjkccte9ec8y6tdv9kzumn9wsqs6amnwvaz7tmwdaejumr0dspzpx77gg2frul26xkzr0gaq9n842u50axpcjhdsa3yeu388vrv5pftuvlj5f) in April 2026 with the sha256 in the audio link.
- Their podcast feed has the same link:
  `curl -s https://soveng.com/dialogues.xml | grep -o '[0-9a-f]*\.m4a' | grep 30666a17`
- Their own copy has that hash. If the download goes silent for 10 seconds, this starts it again:
  `curl -f -y 10 --retry 5 -o publisher.m4a https://haven.dergigi.com/30666a178bbf95e04642d889fa7defabd5d0f97704015f60ee33e975d9f48880.m4a && shasum -a 256 publisher.m4a`

The source nodes do contain the episode already, since that is what they serve. The fetcher's image does not: look at
the `source` and `demo` stages in [`docker/Dockerfile`](docker/Dockerfile).

## The code

| File | |
|---|---|
| [`swarm.py`](swarm.py) | the downloader and the server: one file, Python standard library only |
| [`test_swarm.py`](test_swarm.py) | a test for every case above, and for resume, revival and conflicting manifests |
| [`docker/liar.py`](docker/liar.py) | the dishonest source |
| [`compose.yml`](compose.yml), [`docker/demo.py`](docker/demo.py) | the five nodes, and the guided run described above |
| [`docker/live.py`](docker/live.py), [`docker/nostr.py`](docker/nostr.py) | publishing the run's log to Nostr, standard library only |
| [`site/index.html`](site/index.html) | the website: one file, no build |

Run the tests with Python 3.11 or newer; they take about 7 seconds. With [uv](https://docs.astral.sh/uv/), which fetches
the right Python by itself:

```bash
uv run swarm.py selftest
```

Use it on your own FIPS nodes:

```bash
python3 swarm.py serve --file episode.m4a --port 8000      # on each source node
python3 swarm.py fetch --root <sha256> --out episode.m4a \
    --source a=http://<npub>.fips:8000 --source b=http://<npub>.fips:8000
```

Interrupt a fetch and run the same command again: it checks what it already has and continues.

## How it decides

- **What to trust.** Only the sha256 given as `--root`. A source whose manifest names another file is excluded. If
  sources agree on the file but not on its chunk hashes, the fetch stops, because it cannot tell who is right.
- **Who gets the next chunk.** Whoever is free. Each source has one request in flight, so a stall always costs exactly
  one chunk, and a faster source does more of the work.
- **When a source is gone.** After 3 s without a byte. It is asked again every 10 s and can rejoin, unless it sent 3
  bad chunks.
- **When to give up.** After 60 s without a chunk from anyone. The partial file is kept for the next attempt.

For production I would replace the plain list of chunk hashes with a Merkle tree, so that each chunk can be proven
against the root on its own, and request several chunks per source at a time.

## License

[MIT](LICENSE)
