"""A source that lies: it shows the real manifest but flips one bit in every chunk it sends.

Takes the same arguments as swarm.py serve.
"""
import sys
from pathlib import Path

import swarm

real_manifest = swarm.make_manifest
argv = sys.argv[1:]
at = argv.index("--file") + 1
original = Path(argv[at]).read_bytes()


def manifest_of_the_original(content, chunk_size):
    return real_manifest(original, chunk_size)


tampered = bytearray(original)
for i in range(0, len(tampered), 256 * 1024):
    tampered[i] ^= 1
argv[at] = "/tmp/tampered"
Path(argv[at]).write_bytes(tampered)

swarm.make_manifest = manifest_of_the_original
sys.exit(swarm.main(argv))
