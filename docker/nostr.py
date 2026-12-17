"""Just enough Nostr to publish a signed event: BIP-340 signatures and a relay client.

Standard library only; the signing follows the BIP-340 reference implementation.
"""
import base64
import hashlib
import json
import os
import socket
import ssl
import struct
import time
from urllib.parse import urlsplit

P = 2**256 - 2**32 - 977
N = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141
G = (0x79BE667EF9DCBBAC55A06295CE870B07029BFCDB2DCE28D959F2815B16F81798,
     0x483ADA7726A3C4655DA4FBFC0E1108A8FD17B448A68554199C47D08FFB10D4B8)


def _add(a, b):
    if a is None:
        return b
    if b is None:
        return a
    if a[0] == b[0] and a[1] != b[1]:
        return None
    if a == b:
        lam = 3 * a[0] * a[0] * pow(2 * a[1], P - 2, P) % P
    else:
        lam = (b[1] - a[1]) * pow(b[0] - a[0], P - 2, P) % P
    x = (lam * lam - a[0] - b[0]) % P
    return x, (lam * (a[0] - x) - a[1]) % P


def _mul(point, n):
    result = None
    for i in range(256):
        if n >> i & 1:
            result = _add(result, point)
        point = _add(point, point)
    return result


def _tagged(tag, data):
    tag = hashlib.sha256(tag.encode()).digest()
    return hashlib.sha256(tag + tag + data).digest()


def new_key():
    return int.from_bytes(os.urandom(32), "big") % (N - 1) + 1


def public_key(secret):
    return _mul(G, secret)[0].to_bytes(32, "big").hex()


def sign(secret, message):
    point = _mul(G, secret)
    d = secret if point[1] % 2 == 0 else N - secret
    t = (d ^ int.from_bytes(_tagged("BIP0340/aux", os.urandom(32)), "big")).to_bytes(32, "big")
    k0 = int.from_bytes(_tagged("BIP0340/nonce", t + point[0].to_bytes(32, "big") + message), "big") % N
    r = _mul(G, k0)
    k = k0 if r[1] % 2 == 0 else N - k0
    e = int.from_bytes(_tagged("BIP0340/challenge", r[0].to_bytes(32, "big") + point[0].to_bytes(32, "big") + message), "big") % N
    return (r[0].to_bytes(32, "big") + ((k + e * d) % N).to_bytes(32, "big")).hex()


def verify(pubkey, message, signature):
    x = int(pubkey, 16)
    y = pow(x**3 + 7, (P + 1) // 4, P)
    if (x**3 + 7 - y * y) % P:
        return False
    point = (x, y if y % 2 == 0 else P - y)
    r, s = int(signature[:64], 16), int(signature[64:], 16)
    e = int.from_bytes(_tagged("BIP0340/challenge", bytes.fromhex(signature[:64]) + bytes.fromhex(pubkey) + message), "big") % N
    found = _add(_mul(G, s), _mul(point, N - e))
    return found is not None and found[1] % 2 == 0 and found[0] == r


def event(secret, kind, content, tags=(), created=None):
    pubkey, created = public_key(secret), created or int(time.time())
    serial = json.dumps([0, pubkey, created, kind, list(tags), content], separators=(",", ":"), ensure_ascii=False)
    eid = hashlib.sha256(serial.encode()).digest()
    return {"id": eid.hex(), "pubkey": pubkey, "created_at": created, "kind": kind,
            "tags": list(tags), "content": content, "sig": sign(secret, eid)}


def npub(pubkey):
    """bech32, as in NIP-19."""
    charset = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"
    data, acc, bits = [], 0, 0
    for byte in bytes.fromhex(pubkey):
        acc, bits = acc << 8 | byte, bits + 8
        while bits >= 5:
            bits -= 5
            data.append(acc >> bits & 31)
    if bits:
        data.append(acc << 5 - bits & 31)

    def polymod(values):
        chk = 1
        for v in values:
            top, chk = chk >> 25, (chk & 0x1FFFFFF) << 5 ^ v
            for i, g in enumerate((0x3B6A57B2, 0x26508E6D, 0x1EA119FA, 0x3D4233DD, 0x2A1462B3)):
                chk ^= g if top >> i & 1 else 0
        return chk
    hrp = [ord(c) >> 5 for c in "npub"] + [0] + [ord(c) & 31 for c in "npub"]
    mod = polymod(hrp + data + [0] * 6) ^ 1
    return "npub1" + "".join(charset[d] for d in data + [mod >> 5 * (5 - i) & 31 for i in range(6)])


class Relay:
    """A websocket to one relay: enough to send events and read replies."""

    def __init__(self, url, timeout=10, address=None):
        """address: an IP to use instead of looking up the name."""
        parts = urlsplit(url)
        sock = socket.create_connection((address or parts.hostname, parts.port or 443), timeout=timeout)
        self.sock = ssl.create_default_context().wrap_socket(sock, server_hostname=parts.hostname)
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall(f"GET {parts.path or '/'} HTTP/1.1\r\nHost: {parts.hostname}\r\nUpgrade: websocket\r\n"
                          f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n".encode())
        head = b""
        while b"\r\n\r\n" not in head:
            chunk = self.sock.recv(1)
            if not chunk:
                raise ConnectionError("relay closed during handshake")
            head += chunk
        if b" 101 " not in head.split(b"\r\n")[0]:
            raise ConnectionError(head.split(b"\r\n")[0].decode())

    def send(self, message):
        data, mask = json.dumps(message).encode(), os.urandom(4)
        n = len(data)
        head = bytes([0x81]) + (bytes([0x80 | n]) if n < 126 else
                                bytes([0x80 | 126]) + struct.pack(">H", n) if n < 65536 else
                                bytes([0x80 | 127]) + struct.pack(">Q", n))
        self.sock.sendall(head + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def _exact(self, n):
        data = b""
        while len(data) < n:
            chunk = self.sock.recv(n - len(data))
            if not chunk:
                raise ConnectionError("relay closed")
            data += chunk
        return data

    def receive(self):
        while True:
            first, second = self._exact(2)
            n = second & 127
            if n == 126:
                n = struct.unpack(">H", self._exact(2))[0]
            elif n == 127:
                n = struct.unpack(">Q", self._exact(8))[0]
            data = self._exact(n)
            opcode = first & 15
            if opcode == 1:
                return json.loads(data)
            if opcode == 8:
                raise ConnectionError("relay closed")
            if opcode == 9:  # ping
                self.sock.sendall(bytes([0x8A, 0x80]) + os.urandom(4))

    def publish(self, ev):
        """Sends an event; returns (accepted, message)."""
        self.send(["EVENT", ev])
        while True:
            reply = self.receive()
            if reply[0] == "OK" and reply[1] == ev["id"]:
                return reply[2], reply[3]

    def close(self):
        self.sock.close()


if __name__ == "__main__":  # checks against the BIP-340 test vectors, then a round trip
    assert public_key(3) == "f9308a019258c31049344f85f89d5229b531c845836f99b08601f113bce036f9"
    assert verify("dff1d77f2a671c5f36183726db2341be58feae1da2deced843240f7b502ba659", bytes.fromhex(
        "243f6a8885a308d313198a2e03707344a4093822299f31d0082efa98ec4e6c89"),
        "6896bd60eeae296db48a229ff71dfe071bde413e6d43f917dc8dcf8c78de33418906d11ac976abccb20b091292bff4ea897efcb639ea871cfa95f6de339e4b0a")
    secret = new_key()
    ev = event(secret, 1, "hello")
    assert verify(ev["pubkey"], bytes.fromhex(ev["id"]), ev["sig"])
    assert npub("9bde421491f3ead1ac21bd1d01667aab947f4c1c4aed87624cf2273b06ca052b") == \
        "npub1n00yy9y3704drtpph5wszen64w287nquftkcwcjv7gnnkpk2q54s73000n"
    print("nostr ok")
