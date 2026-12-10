"""Offline tests for multi-chunk NoiseTransportFrame reassembly in Gateway._read_frame."""
import threading
from types import SimpleNamespace

import muse


class _IdentityNoise:
    def decrypt(self, b):
        return b


class _FakeWS:
    def __init__(self, frames):
        self.frames = list(frames)

    def recv(self):
        return self.frames.pop(0), 0


def _gateway(frames):
    gw = muse.Gateway.__new__(muse.Gateway)
    gw.ws = _FakeWS(frames)
    gw.noise = _IdentityNoise()
    gw._recv_lock = threading.Lock()
    gw._pending_chunks = {}
    return gw


def _response_bytes(stream_id, body):
    sf = muse.ServiceFrame(stream_id=stream_id)
    sf.response.status = 200
    sf.response.body = body
    sf.response.end_body = True
    return muse.ServiceResponse(payload=sf.SerializeToString()).SerializeToString()


def _chunks(payload, count, chunk_id=0, order=None):
    size = -(-len(payload) // count)
    indexes = range(count) if order is None else order
    return [
        muse.NoiseTransportFrame(
            chunk_id=chunk_id,
            chunk_index=index,
            total_chunks=count,
            payload=payload[index * size:(index + 1) * size],
        ).SerializeToString()
        for index in indexes
    ]


def test_single_chunk_unchanged():
    body = b"x" * 100
    gw = _gateway(_chunks(_response_bytes(5, body), 1))
    sf = gw._read_frame()
    assert sf.stream_id == 5 and sf.response.body == body


def test_multi_chunk_in_order():
    body = bytes(range(250)) * 800  # Larger than one Noise frame.
    gw = _gateway(_chunks(_response_bytes(7, body), 4))
    sf = gw._read_frame()
    assert sf.response.body == body
    assert gw._pending_chunks == {}


def test_multi_chunk_out_of_order_and_duplicate():
    body = bytes(range(250)) * 600
    frames = _chunks(_response_bytes(9, body), 3, chunk_id=42, order=[2, 0, 0, 1])
    gw = _gateway(frames)
    assert gw._read_frame().response.body == body


def test_abandoned_set_is_evicted_by_count():
    abandoned = []
    for k in range(muse.Gateway.MAX_PENDING_SETS + 10):
        abandoned += _chunks(b"a" * 10, 2, chunk_id=1000 + k)[:1]  # first half only
    good = _chunks(_response_bytes(1, b"ok"), 1)
    gw = _gateway(abandoned + good)
    assert gw._read_frame().response.body == b"ok"
    assert list(gw._pending_chunks) == list(range(1010, 1000 + muse.Gateway.MAX_PENDING_SETS + 10))


def test_abandoned_set_is_evicted_by_bytes(monkeypatch):
    monkeypatch.setattr(muse.Gateway, "MAX_PENDING_BYTES", 1000)
    first = _chunks(_response_bytes(1, b"a" * 1200), 2, chunk_id=1)
    second = _chunks(_response_bytes(2, b"b" * 1200), 2, chunk_id=2)
    good = _chunks(_response_bytes(3, b"ok"), 1)
    gw = _gateway(first[:1] + second[:1] + good)

    assert gw._read_frame().response.body == b"ok"
    assert list(gw._pending_chunks) == [2]


def test_abandoned_set_expires_by_age(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(muse, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    stale = _chunks(b"s" * 10, 2, chunk_id=1)[:1]
    fresh = _chunks(_response_bytes(3, b"fresh"), 2, chunk_id=2)
    gw = _gateway(stale + fresh)
    real_recv = gw.ws.recv

    def recv():
        if len(gw.ws.frames) == 2:  # stale half consumed; time passes
            clock[0] += muse.Gateway.PENDING_TTL_S + 1
        return real_recv()
    gw.ws.recv = recv
    assert gw._read_frame().response.body == b"fresh"
    assert gw._pending_chunks == {}


def test_complete_response_respects_byte_limit(monkeypatch):
    monkeypatch.setattr(muse.Gateway, "MAX_PENDING_BYTES", 100)
    oversized = _response_bytes(1, b"x" * 120)
    frames = _chunks(oversized, 2, chunk_id=1)
    frames += _chunks(_response_bytes(2, b"next response"), 1)
    gw = _gateway(frames)

    assert gw._read_frame().response.body == b"next response"
    assert gw._pending_chunks == {}


def test_single_frame_expires_an_older_partial_response(monkeypatch):
    clock = iter([0, muse.Gateway.PENDING_TTL_S])
    monkeypatch.setattr(muse, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    incomplete = _chunks(_response_bytes(1, b"partial"), 2, chunk_id=1)
    frames = incomplete[:1] + _chunks(_response_bytes(2, b"next response"), 1)
    gw = _gateway(frames)

    assert gw._read_frame().response.body == b"next response"
    assert gw._pending_chunks == {}
