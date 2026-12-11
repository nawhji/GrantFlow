"""GrantFlow: receiver grants, paced round-robin sending, selective repair.

Stage 3: multi-source admission stays conservative until every current large
message returns grant-driven DATA without gaps or repair evidence, and no
source has overlapped large messages during the current busy period. Only then
may the reservation target grow from512 to768 fragments. Existing grants are
never revoked when the target decreases. Wire format and loss timers match
the preserved Stage2 implementation.

All lengths and timers below use the simulator's wire units. The entire
submission is self-contained in this file and uses only the public API.

Receiver control flags advertise an initial-data rate share in Mbps, based
on sources observed within 0.5 wire seconds. This advice grants no new data.
Wire v3 adds a bounded unsolicited prefix. Only subsequent fragments consume
receiver grant reservations. Homogeneous one-fragment messages can share a
datagram with explicit base ID, count and stride. No workload schedule is used.
Framed wire v5 packs version/kind into one byte and rate advice into one byte,
retaining four uint32 fields: 18-byte header, 1454-byte DATA fragments.
Whole-message STATUS/REPAIR use7/11 bytes, preserving full message and repair IDs.
The compact extension uses 5-byte DATA/DONE headers for whole messages up to
1467 bytes; the DATA prefix is 0xA3 and DONE carries a rate byte plus ID.
Framed DATA arg1
is a nonzero sender-local token. GRANT arg0 is cumulative unique payload
bytes received; arg1 remains the cumulative grant end. Its 8-byte body echoes
one DATA token and the receiver's ACK batching delay in microseconds.
Authorization and delivery progress are independent, monotone counters.
"""

from __future__ import annotations

import struct
from collections import OrderedDict, deque
from dataclasses import dataclass, field

from transportlab.api import Receiver, Sender

SCENARIO = "datacenter"

VERSION = 5
REQUEST, GRANT, DATA, REPAIR, STATUS, DONE = range(1, 7)
BATCH_DATA, BATCH_DONE = 7, 8
INITIAL_SEGMENTS = 64
INITIAL_BPS = 10_000_000
SMALL_BATCH_BYTES = 256
MAX_BATCH_COUNT = 1024
SMALL_ACK_DELAY_S = .0001
class _WireHeader:
    # Version and kind each occupy four bits; a source-share hint fits uint8.
    # Keep all message IDs, lengths, credit/progress and token fields uint32.
    _wire = struct.Struct("!BBIIII")
    size = _wire.size

    def pack(self, version, kind, flags, msg_id, total, arg0, arg1):
        return self._wire.pack((version << 4) | kind, flags, msg_id, total, arg0, arg1)

    def unpack_from(self, data):
        tag, flags, msg_id, total, arg0, arg1 = self._wire.unpack_from(data)
        return tag >> 4, tag & 15, flags, msg_id, total, arg0, arg1

HEADER = _WireHeader()
FEEDBACK = struct.Struct("!II")  # echoed DATA token, receiver ACK delay in microseconds
MAX_DATAGRAM = 1472
SHORT_HEADER = struct.Struct("!BI")
SHORT_TAG = 0xA3
SHORT_STATUS_TAG = 0xA4
SHORT_REPAIR_TAG = 0xA5
SHORT_STATUS = struct.Struct("!BIH")
SHORT_REPAIR = struct.Struct("!BIHI")
SHORT_BYTES = MAX_DATAGRAM - SHORT_HEADER.size
SEGMENT_BYTES = MAX_DATAGRAM - HEADER.size
MAX_REPAIR_INDICES = SEGMENT_BYTES // 4

# Wire-unit rates for the supplied scaled datacenter. Three senders at
# 48 Mbps leave headroom on a 150 Mbps rack uplink for control traffic.
# Start conservatively even with one destination: rack uplinks are shared.
# Rate growth requires measured delivery progress and low queueing delay.
# A short probe precedes each lasting increase. Every active destination
# must return probe feedback before a higher rate can become persistent.
# Congestion or repair feedback returns the sender toward its safe start rate.
SEND_BPS = 48_000_000
MAX_SEND_BPS = 100_000_000
RATE_GAIN = 1.10
FEEDBACK_EVERY = 32
FEEDBACK_DELAY_S = .01
COMPACT_BURST_WIRE = int(SEND_BPS * FEEDBACK_DELAY_S / 8)
MAX_TX_SAMPLES = 16384
RATE_PROBE_S = .02
CONTROL_BPS = 100_000_000
GRANT_BUDGET = 1024
CONFIRMED_GRANT_BUDGET = 3 * GRANT_BUDGET // 4
GRANT_QUANTUM = 32
GRANT_BATCH_S = 0.0005
GRANT_RATE_BPS = 100_000_000
SCAN_S = 0.01
INITIAL_RTO_S = 0.20
MAX_RTO_S = 1.4
REPAIR_IDLE_S = 0.15
REORDER_GRACE_S = 0.04


def _segments(size):
    return 1 if size <= SHORT_BYTES else (size + SEGMENT_BYTES - 1) // SEGMENT_BYTES


def _packet(kind, msg_id, total, arg0=0, arg1=0, body=b""):
    # An entire compact message has exactly one possible missing fragment.
    # Retain message length and full repair sequence; only implicit index 0
    # and the common framed header are omitted, never application bytes.
    if kind == STATUS and 0 <= total <= SHORT_BYTES and arg0 == arg1 == 0 and not body:
        return SHORT_STATUS.pack(SHORT_STATUS_TAG, msg_id, total)
    if (kind == REPAIR and 0 <= total <= SHORT_BYTES and arg0 and arg1 == 1
            and body == struct.pack("!I", 0)):
        return SHORT_REPAIR.pack(SHORT_REPAIR_TAG, msg_id, total, arg0)
    if kind == DATA and total <= SHORT_BYTES and arg0 == 0 and len(body) == total:
        return SHORT_HEADER.pack(SHORT_TAG, msg_id) + body
    if kind == DONE and total <= SHORT_BYTES:
        return SHORT_HEADER.pack(0, msg_id)
    if kind == GRANT and not body:
        body = FEEDBACK.pack(0, 0)
    return HEADER.pack(VERSION, kind, 0, msg_id, total, arg0, arg1) + body


def _decode(data):
    """Reject malformed packets before they can change protocol state."""
    if len(data) == SHORT_STATUS.size and data[0] == SHORT_STATUS_TAG:
        _, msg_id, total = SHORT_STATUS.unpack(data)
        if total <= SHORT_BYTES:
            return STATUS, msg_id, total, 0, 0, b""
        return None
    if len(data) == SHORT_REPAIR.size and data[0] == SHORT_REPAIR_TAG:
        _, msg_id, total, seq = SHORT_REPAIR.unpack(data)
        if total <= SHORT_BYTES and seq:
            return REPAIR, msg_id, total, seq, 1, (0,)
        return None
    if SHORT_HEADER.size <= len(data) <= MAX_DATAGRAM and data[0] == SHORT_TAG:
        _, msg_id = SHORT_HEADER.unpack_from(data)
        body = bytes(data[SHORT_HEADER.size:])
        return DATA, msg_id, len(body), 0, 1, body
    if len(data) == SHORT_HEADER.size and data[0] <= 100:
        return DONE, SHORT_HEADER.unpack(data)[1], -1, 0, 1, b""
    if not HEADER.size <= len(data) <= MAX_DATAGRAM:
        return None
    version, kind, flags, msg_id, total, a, b = HEADER.unpack_from(data)
    if version != VERSION or kind not in range(REQUEST, BATCH_DONE + 1):
        return None
    if flags > 100 or flags and kind not in (GRANT, DONE, BATCH_DONE):
        return None
    body = bytes(data[HEADER.size:])
    n = _segments(total)
    if kind in (BATCH_DATA, BATCH_DONE):
        if not (0 <= total <= SMALL_BATCH_BYTES and 2 <= a <= MAX_BATCH_COUNT
                and b > 0 and msg_id + (a - 1) * b <= 0xFFFFFFFF):
            return None
        if len(body) != (a * total if kind == BATCH_DATA else 0):
            return None
    elif kind == DATA:
        if a >= n or not b or len(body) != (total if n == 1 else min(SEGMENT_BYTES, total - a * SEGMENT_BYTES)):
            return None
    elif kind == REPAIR:
        if not a or not 1 <= b <= MAX_REPAIR_INDICES or len(body) != 4 * b:
            return None
        indices = struct.unpack(f"!{b}I", body)
        if any(i >= n for i in indices):
            return None
        body = indices
    elif kind == GRANT:
        if b > n or a > min(total, b * SEGMENT_BYTES) or len(body) != FEEDBACK.size:
            return None
    elif body or a != 0:
        return None
    elif kind in (REQUEST, DONE) and b != n:
        return None
    elif kind == STATUS and b != 0:
        return None
    return kind, msg_id, total, a, b, body


@dataclass
class _PathTiming:
    srtt: float | None = None
    jitter: float = 0.0
    reorder: float = 0.0

    def observe_rtt(self, sample):
        sample = min(MAX_RTO_S, max(SCAN_S, sample))
        if self.srtt is None:
            self.srtt = sample
        else:
            deviation = abs(self.srtt - sample)
            self.jitter = .75 * self.jitter + .25 * deviation
            self.srtt = .875 * self.srtt + .125 * sample

    def observe_reorder(self, sample):
        # Only samples without a prior repair request are unambiguous.
        self.reorder = min(.4, max(.98 * self.reorder, 1.5 * sample + SCAN_S))

    @property
    def gap_wait(self):
        estimate = 0 if self.srtt is None else .5 * self.srtt + 2 * self.jitter
        return min(.2, max(REORDER_GRACE_S, estimate, self.reorder))

    @property
    def idle_wait(self):
        # Never let jitter make loss recovery wait without a finite bound.
        return max(REPAIR_IDLE_S, self.gap_wait)


@dataclass
class _Sending:
    dst: str
    addr: tuple
    payload: bytes
    n: int
    grant_end: int
    next_unsent: int = 0
    repairs: deque = field(default_factory=deque)
    repair_set: set = field(default_factory=set)
    repair_ids: set = field(default_factory=set)
    repair_history: deque = field(default_factory=deque)
    probe_at: float = 0.0
    rto: float = INITIAL_RTO_S
    received_bytes: int = 0
    compact_sent_at: float | None = None
    compact_tx_count: int = 0
    compact_queried: bool = False


@dataclass
class _Receiving:
    addr: tuple
    msg_id: int
    total: int
    n: int
    grant_end: int
    chunks: dict = field(default_factory=dict)
    last_new: float = 0.0
    last_grant: float = 0.0
    repair_at: float = 0.0
    repair_interval: float = REPAIR_IDLE_S
    repair_seq: int = 0
    highest_seen: int = -1
    gaps: dict = field(default_factory=dict)
    first_grant_at: float | None = None
    grant_sent_end: int = 0
    rtt_sampled: bool = False
    grant_batches: list = field(default_factory=list)
    repair_requested: set = field(default_factory=set)
    received_bytes: int = 0
    echo_token: int = 0
    echo_received_at: float = 0.0
    feedback_count: int = 0

    @property
    def key(self):
        return self.addr, self.msg_id

    @property
    def large(self):
        return self.n > INITIAL_SEGMENTS

    @property
    def initial_end(self):
        return min(self.n, INITIAL_SEGMENTS)

    @property
    def reservation(self):
        return self.grant_end - self.initial_end - sum(i >= self.initial_end for i in self.chunks)


@dataclass
class _DeliveryPath:
    samples: deque = field(default_factory=lambda: deque(maxlen=128))

    def baseline(self, now):
        # Expire evidence when it is read, even if this path has gone idle.
        while self.samples and now - self.samples[0][0] > 2:
            self.samples.popleft()
        return min((sample for _, sample in self.samples), default=None)

    def observe(self, now, rtt):
        self.samples.append((now, max(.001, rtt)))
        return self.baseline(now)


class GrantFlowSender(Sender):
    def on_start(self):
        self.messages = {}
        self.ready = deque()
        self.ready_set = set()
        self.controls = OrderedDict()
        self.next_tx = self.now()
        self.prefer_control = True
        self.rate_bps = float(SEND_BPS)
        self.delivery_paths = {}
        self.compact_burst_wire = 0
        self.compact_paths = {}
        self.compact_evidence = {}
        self.compact_cooldown = 0.0
        self.tx_samples = OrderedDict()
        self.next_token = 0
        self.sent_wire = 0
        self.epoch_at = None
        self.epoch_sent = 0
        self.epoch_received = 0
        self.cooldown_until = 0.0
        self.base_rate = float(SEND_BPS)
        self.probe = None
        self.probe_sequence = 0
        self.last_tx_at = None
        self.last_tx_wire = 0
        self.next_initial = {}
        self.initial_rates = {}
        self.last_initial = {}

    def _set_rate(self, rate):
        previous = self.rate_bps
        self.rate_bps = min(float(MAX_SEND_BPS), max(float(SEND_BPS), rate))
        if self.rate_bps < previous and self.last_tx_at is not None:
            earliest = self.last_tx_at + 8 * self.last_tx_wire / self.rate_bps
            if self.next_tx < earliest:
                self.next_tx = earliest
                if self.timer_pending("tx"):
                    self.cancel_timer("tx")
                    self._wake()

    def _reset_rate(self):
        self.base_rate = float(SEND_BPS)
        self._set_rate(self.base_rate)
        self.probe = None
        self.cancel_timer("rate_probe_end")
        self.cancel_timer("rate_probe_result")
        self.epoch_at = None
        self.epoch_received = 0
        self.cooldown_until = self.now()

    def _congestion(self, rtt=.1):
        self.compact_cooldown = max(self.compact_cooldown, self.now() + 2 * rtt)
        self.base_rate = max(float(SEND_BPS), self.base_rate * .8)
        self._set_rate(self.base_rate)
        if self.probe is not None:
            self.probe['failed'] = True
        self.cooldown_until = max(self.cooldown_until, self.now() + 2 * rtt)

    def _feedback(self, msg_id, state, received, echo=0, ack_delay_us=0):
        # Cumulative unique bytes never create credit twice. A delayed GRANT
        # can still enlarge authorization even when its feedback is stale.
        if not state.received_bytes < received <= min(len(state.payload), state.next_unsent * SEGMENT_BYTES):
            return
        delta = received - state.received_bytes
        state.received_bytes = received
        now = self.now()
        path = self.delivery_paths.setdefault(state.addr, _DeliveryPath())
        sample = self.tx_samples.get(echo)
        baseline = path.baseline(now)
        if sample is not None and sample[0] == msg_id and sample[1] == state.addr:
            self.tx_samples.pop(echo, None)
            elapsed = now - sample[2]
            ack_delay = ack_delay_us / 1_000_000
            if 0 <= ack_delay < elapsed:
                rtt = elapsed - ack_delay
                baseline = path.observe(now, rtt)
                if self.probe is not None and sample[3] == self.probe['id']:
                    self.probe['seen'].add(state.addr)
                if rtt - baseline > max(.0005, .005 * baseline):
                    self._congestion(baseline)
        if baseline is None:
            return
        if self.epoch_at is None:
            self.epoch_at = now
            self.epoch_sent = self.sent_wire
            self.epoch_received = 0
            return
        self.epoch_received += delta
        elapsed = now - self.epoch_at
        if elapsed < max(.05, baseline):
            return
        utilization = 8 * (self.sent_wire - self.epoch_sent) / elapsed
        delivered_rate = 8 * self.epoch_received / elapsed
        # A sender waiting for application data or grants does not need a
        # faster pacer. Growth also pauses for two RTTs after congestion.
        active_paths = {s.addr for s in self.messages.values()}
        baselines = {addr: self.delivery_paths[addr].baseline(now)
                     if addr in self.delivery_paths else None for addr in active_paths}
        if (self.probe is None and now >= self.cooldown_until and self.ready
                and all(value is not None for value in baselines.values())
                and utilization >= .8 * self.base_rate
                and delivered_rate >= .7 * self.base_rate
                and self.base_rate < MAX_SEND_BPS):
            # Bound an exploratory burst before waiting for its returning
            # feedback; a full RTT of overshoot could overflow a shared rack.
            self.probe_sequence += 1
            target = min(float(MAX_SEND_BPS), self.base_rate * RATE_GAIN)
            paths = active_paths
            probe_rtt = max(baselines.values())
            self.probe = dict(id=self.probe_sequence, target=target,
                              paths=paths, seen=set(), failed=False)
            self._set_rate(target)
            self.set_timer("rate_probe_end", RATE_PROBE_S)
            self.set_timer("rate_probe_result", RATE_PROBE_S + probe_rtt + 2 * FEEDBACK_DELAY_S)
        self.epoch_at = now
        self.epoch_sent = self.sent_wire
        self.epoch_received = 0

    def on_app_data(self, msg):
        if not 0 <= msg.msg_id <= 0xFFFFFFFF or not 0 <= msg.size <= 0xFFFFFFFF:
            raise ValueError("GrantFlow v3 requires uint32 message IDs and lengths")
        if msg.msg_id in self.messages:
            raise ValueError("application reused an active message ID")
        payload = bytes(msg.payload)
        if len(payload) != msg.size:
            raise ValueError("application size does not match payload")
        if not self.messages:
            self.compact_burst_wire = 0
        if not self.messages or (msg.dst not in {s.dst for s in self.messages.values()}):
            self._reset_rate()
        n = _segments(msg.size)
        state = _Sending(msg.dst, tuple(self.peer(msg.dst)), payload, n,
                         min(n, INITIAL_SEGMENTS))
        self.messages[msg.msg_id] = state
        if n == 1 and msg.size > SMALL_BATCH_BYTES:
            self.compact_burst_wire = min(COMPACT_BURST_WIRE,
                self.compact_burst_wire + msg.size + SHORT_HEADER.size + 28)
        self._progress(msg.msg_id, state)
        if state.grant_end:
            self._ready(msg.msg_id)
        else:
            self.controls[msg.msg_id] = REQUEST
        self._wake()
        self._watch()

    def _progress(self, msg_id, state):
        state.rto = INITIAL_RTO_S
        state.probe_at = self.now() + state.rto * (1 + (msg_id % 17) / 100)

    def _ready(self, msg_id):
        state = self.messages.get(msg_id)
        if (state is not None and msg_id not in self.ready_set
                and (state.repairs or state.next_unsent < state.grant_end)):
            self.ready.append(msg_id)
            self.ready_set.add(msg_id)

    def _initial_rate(self, addr):
        rate, expires = self.initial_rates.get(addr, (INITIAL_BPS, 0))
        return min(self.rate_bps, rate if self.now() < expires else INITIAL_BPS)

    def _initial_due(self, state):
        index = state.repairs[0] if state.repairs else state.next_unsent
        if index >= INITIAL_SEGMENTS:
            return self.now()
        at, wire = self.last_initial.get(state.addr, (self.now(), 0))
        return max(self.next_initial.get(state.addr, self.now()), at + 8*wire/self._initial_rate(state.addr))

    def _wake(self):
        if (self.controls or self.ready) and not self.timer_pending("tx"):
            due = self.next_tx
            if not self.controls:
                due = max(due, min((self._initial_due(self.messages[i]) for i in self.ready if i in self.messages), default=self.now()))
            delay = due - self.now()
            self.set_timer("tx", max(1e-9, delay) if delay > 0 else 0.0)

    def _watch(self):
        if self.messages and not self.timer_pending("maintenance"):
            self.set_timer("maintenance", SCAN_S)

    def on_datagram(self, data, addr):
        packet = _decode(data)
        if packet is None:
            return
        kind, msg_id, total, a, b, body = packet
        hint = data[0] if len(data) == SHORT_HEADER.size else data[1]
        state = self.messages.get(msg_id)
        if total == -1 and state is not None and len(state.payload) <= SHORT_BYTES:
            total = len(state.payload)
        if (hint and kind in (GRANT, DONE, BATCH_DONE) and state is not None
                and tuple(addr) == state.addr and total == len(state.payload)):
            self.initial_rates[state.addr] = (max(INITIAL_BPS, min(MAX_SEND_BPS, hint*1_000_000)), self.now()+1.0)
        if kind == BATCH_DONE:
            for i in range(a):
                self.on_datagram(_packet(DONE, msg_id + i*b, total, arg1=1), addr)
            return
        state = self.messages.get(msg_id)
        if state is None or tuple(addr) != state.addr or total != len(state.payload):
            return
        if kind == DONE:
            # Karn: learn DATA-to-DONE RTT only when the DATA had one send
            # and no STATUS. Batched and repaired messages are ambiguous.
            if (state.compact_tx_count == 1 and not state.compact_queried
                    and state.compact_sent_at is not None):
                now = self.now()
                path = self.compact_paths.setdefault(state.addr, _DeliveryPath())
                sample = now - state.compact_sent_at
                baseline = path.observe(now, sample)
                healthy = sample - baseline <= max(.002, .05 * baseline)
                self.compact_evidence[state.addr] = (now, healthy)
                if not healthy:
                    self.compact_cooldown = max(self.compact_cooldown, now + 2 * baseline)
            self._feedback(msg_id, state, len(state.payload))
            del self.messages[msg_id]
            self.controls.pop(msg_id, None)
            if not self.messages:
                self.cancel_timer("maintenance")
        elif kind == GRANT:
            echo, delay_us = FEEDBACK.unpack(body)
            self._feedback(msg_id, state, a, echo, delay_us)
            if b > state.grant_end:
                state.grant_end = b
                self.controls.pop(msg_id, None)
                self._progress(msg_id, state)
            self._ready(msg_id)
        elif kind == REPAIR:
            if a in state.repair_ids:
                return
            if any(index < state.next_unsent for index in body):
                path = self.delivery_paths.get(state.addr)
                baseline = path.baseline(self.now()) if path is not None else None
                self._congestion(baseline if baseline is not None else .1)
            state.repair_ids.add(a)
            state.repair_history.append(a)
            if len(state.repair_history) > 128:
                state.repair_ids.remove(state.repair_history.popleft())
            for index in body:
                # A still-unsent fragment remains in the ordinary send order.
                # A REPAIR arriving before its GRANT cannot enlarge the grant.
                if index < min(state.next_unsent, state.grant_end) and index not in state.repair_set:
                    state.repairs.append(index)
                    state.repair_set.add(index)
            self._ready(msg_id)
        self._wake()

    def _batch_data(self, msg_id, state):
        size = len(state.payload)
        if size > SMALL_BATCH_BYTES or state.next_unsent or state.repairs:
            return None
        limit = min(MAX_BATCH_COUNT, SEGMENT_BYTES // size if size else MAX_BATCH_COUNT)
        candidates = {i for i in self.ready if i > msg_id and i in self.messages
                      and self.messages[i].addr == state.addr
                      and len(self.messages[i].payload) == size
                      and self.messages[i].next_unsent == 0
                      and not self.messages[i].repairs}
        if not candidates:
            return None
        stride = min(candidates) - msg_id
        ids = [msg_id]
        while len(ids) < limit and msg_id + len(ids)*stride in candidates:
            ids.append(msg_id + len(ids)*stride)
        if len(ids) < 2:
            return None
        chosen = set(ids)
        self.ready = deque(i for i in self.ready if i not in chosen)
        self.ready_set.difference_update(chosen)
        for i in ids:
            item = self.messages[i]
            item.next_unsent = 1
            item.probe_at = self.now() + item.rto * (1 + (i % 17) / 100)
        return _packet(BATCH_DATA, msg_id, size, len(ids), stride,
                       b''.join(self.messages[i].payload for i in ids))

    def _compact_rate(self, state):
        # A recent clean round trip to every active compact destination is
        # required before a limited fanout increase. Keep framed transfer
        # congestion control independent and never infer future link events.
        if (state.n != 1 or len(state.payload) <= SMALL_BATCH_BYTES
                or self.compact_burst_wire < COMPACT_BURST_WIRE
                or self.now() < self.compact_cooldown):
            return self.rate_bps
        paths = {s.addr for s in self.messages.values() if s.n == 1}
        if len(paths) < 6:
            return self.rate_bps
        for addr in paths:
            at, healthy = self.compact_evidence.get(addr, (-1e9, False))
            if not healthy or self.now() - at > 2.0:
                return self.rate_bps
        return max(self.rate_bps, min(MAX_SEND_BPS, 1.25 * SEND_BPS))

    def _transmit(self):
        while self.ready and self.ready[0] not in self.messages:
            self.ready_set.discard(self.ready.popleft())
        available = False
        for _ in range(len(self.ready)):
            if self.ready[0] not in self.messages:
                self.ready_set.discard(self.ready.popleft())
                continue
            if self._initial_due(self.messages[self.ready[0]]) <= self.now() + 1e-12:
                available = True
                break
            self.ready.rotate(-1)
        if not available:
            if not self.controls:
                self._wake()
                return
            self.prefer_control = True
        packet = None
        rate = SEND_BPS
        if self.controls and (self.prefer_control or not self.ready):
            msg_id, kind = self.controls.popitem(last=False)
            state = self.messages.get(msg_id)
            if state is not None:
                if kind == STATUS:
                    state.compact_queried = True
                packet = _packet(kind, msg_id, len(state.payload),
                                 arg1=state.n if kind == REQUEST else 0)
                state.probe_at = self.now() + state.rto * (1 + (msg_id % 17) / 100)
            self.prefer_control = False
        elif self.ready:
            msg_id = self.ready.popleft()
            self.ready_set.remove(msg_id)
            state = self.messages[msg_id]
            packet = self._batch_data(msg_id, state)
            if packet is not None:
                rate = self.rate_bps
                self.sent_wire += len(packet) + 28
                self.prefer_control = True
            else:
                if state.repairs:
                    index = state.repairs.popleft()
                    state.repair_set.remove(index)
                elif state.next_unsent < state.grant_end:
                    index = state.next_unsent
                    state.next_unsent += 1
                else:
                    self._wake()
                    return
                body = state.payload if state.n == 1 else state.payload[index * SEGMENT_BYTES:(index + 1) * SEGMENT_BYTES]
                self.next_token = self.next_token % 0xFFFFFFFF + 1
                while self.next_token in self.tx_samples:
                    self.next_token = self.next_token % 0xFFFFFFFF + 1
                token = self.next_token
                self.tx_samples[token] = (msg_id, state.addr, self.now(),
                                          self.probe['id'] if self.probe is not None and self.rate_bps > self.base_rate else 0)
                if len(self.tx_samples) > MAX_TX_SAMPLES:
                    self.tx_samples.popitem(last=False)
                packet = _packet(DATA, msg_id, len(state.payload), index, token, body)
                if state.n == 1 and len(state.payload) > SMALL_BATCH_BYTES:
                    if state.compact_sent_at is None:
                        state.compact_sent_at = self.now()
                    state.compact_tx_count += 1
                rate = self._compact_rate(state)
                self.sent_wire += len(packet) + 28
                # Account for local pacing wait before declaring a peer silent.
                state.probe_at = self.now() + state.rto * (1 + (msg_id % 17) / 100)
                self._ready(msg_id)
                self.prefer_control = True
        if packet is not None:
            if packet[0] == SHORT_TAG or (packet[0] >> 4 == VERSION and ((packet[0] & 15) == BATCH_DATA or ((packet[0] & 15) == DATA and HEADER.unpack_from(packet)[5] < INITIAL_SEGMENTS))):
                self.last_initial[state.addr] = (self.now(), len(packet)+28)
                self.next_initial[state.addr] = self.now() + 8*(len(packet)+28)/self._initial_rate(state.addr)
            self.send_datagram(packet, to=state.dst)
            self.last_tx_at = self.now()
            self.last_tx_wire = len(packet) + 28
            self.next_tx = self.now() + 8 * (len(packet) + 28) / rate
        self._wake()

    def on_timer(self, name):
        if name == "tx":
            self._transmit()
        elif name == "rate_probe_end":
            self._set_rate(self.base_rate)
        elif name == "rate_probe_result":
            if self.probe is not None:
                if (self.probe['paths'].issubset(self.probe['seen']) and not self.probe['failed']
                        and self.now() >= self.cooldown_until):
                    self.base_rate = self.probe['target']
                self._set_rate(self.base_rate)
                self.probe = None
                # Keep valid epoch accounting gathered while feedback returned.
        elif name == "maintenance":
            now = self.now()
            for msg_id, state in self.messages.items():
                if (now >= state.probe_at and msg_id not in self.controls
                        and not state.repairs and state.next_unsent >= state.grant_end):
                    self.controls[msg_id] = REQUEST if not state.grant_end else STATUS
                    state.rto = min(MAX_RTO_S, state.rto * 1.5)
            self._wake()
            self._watch()


class GrantFlowReceiver(Receiver):
    def on_start(self):
        self.active_sources = {}
        self.shared_backlog = False
        self.receiving = {}
        self.timing = {}
        self.complete = {}
        self.reserved = 0
        self.waiting = OrderedDict()
        self.waiting_set = set()
        self.urgent = OrderedDict()
        self.grants = OrderedDict()
        self.next_tx = self.now()
        self.next_grant = self.now()
        self.paced_grants = False
        self.feedback_pending = set()

    def _new(self, addr, msg_id, total):
        n = _segments(total)
        # A peer with overlapping large messages shares its own pacer. Keep
        # conservative aggregate admission for the rest of this busy period.
        if n > INITIAL_SEGMENTS and any(s.large and s.addr == tuple(addr)
                                       for s in self.receiving.values()):
            self.shared_backlog = True
        state = _Receiving(tuple(addr), msg_id, total, n,
                           min(n, INITIAL_SEGMENTS),
                           grant_sent_end=min(n, INITIAL_SEGMENTS),
                           last_new=self.now(), last_grant=self.now())
        self.receiving[state.key] = state
        self.timing.setdefault(state.addr, _PathTiming())
        if state.large:
            self._wait(state)
        if not self.timer_pending("repair"):
            self.set_timer("repair", SCAN_S)
        return state

    def _budget(self):
        # More senders need a smaller aggregate window to avoid incast queues.
        # This is an admission target: grants already issued are never revoked.
        peers = {s.addr for s in self.receiving.values() if s.large}
        if len(peers) <= 1:
            return GRANT_BUDGET
        # Promote only after every active path returned grant-driven DATA.
        # Gaps or any repair in the current messages retain the safe budget;
        # already issued credit remains valid if the target decreases.
        clean = not self.shared_backlog and all(s.rtt_sampled and s.initial_end in s.chunks
                    for s in self.receiving.values() if s.large)
        clean = clean and not any(s.gaps or s.repair_requested
                                  for s in self.receiving.values() if s.large)
        return CONFIRMED_GRANT_BUDGET if clean else max(1, GRANT_BUDGET // 2)

    def _wait(self, state):
        if state.grant_end < state.n and state.key not in self.waiting_set:
            self.waiting.setdefault(state.addr, deque()).append(state.key)
            self.waiting_set.add(state.key)
        if self.waiting and self.reserved < self._budget() and not self.timer_pending("allocate"):
            self.set_timer("allocate", max(GRANT_BATCH_S, self.next_grant - self.now()))

    def _allocate(self):
        # Rotate senders, then messages within each sender, using one shared
        # receiver budget. A duplicate REQUEST never reserves slots again.
        budget = self._budget()
        # Multiple senders can overflow the receiver even when their entire
        # messages fit in the window. Pace their initial grants as well.
        peers = {s.addr for s in self.receiving.values() if s.large}
        self.paced_grants = (len(peers) > 1 or
                            sum(s.n - len(s.chunks)
                                for s in self.receiving.values() if s.large) > budget)
        while self.waiting and self.reserved < budget:
            addr, queue = self.waiting.popitem(last=False)
            key = queue.popleft()
            self.waiting_set.discard(key)
            state = self.receiving.get(key)
            if state is not None:
                count = min(GRANT_QUANTUM, budget - self.reserved,
                            state.n - state.grant_end)
                if count:
                    state.grant_end += count
                    state.last_grant = self.now()
                    self.reserved += count
                    self._control(GRANT, key)
                    if self.paced_grants:
                        self.next_grant = self.now() + count * 1500 * 8 / GRANT_RATE_BPS
                if state.grant_end < state.n:
                    queue.append(key)
                    self.waiting_set.add(key)
            if queue:
                self.waiting[addr] = queue
            if self.paced_grants:
                break
        if self.waiting and self.reserved < budget:
            self.set_timer("allocate", max(GRANT_BATCH_S, self.next_grant - self.now()))

    def _control(self, kind, key, seq=0, indices=()):
        queue = self.grants if kind == GRANT else self.urgent
        queue[(kind, key, seq)] = indices
        if not self.timer_pending("control"):
            delay = SMALL_ACK_DELAY_S if kind == DONE and self.complete[key][0] <= SMALL_BATCH_BYTES else 0.0
            self.set_timer("control", max(delay, self.next_tx - self.now()))

    def _send_control(self):
        packet = None
        while self.urgent or self.grants:
            queue = self.urgent if self.urgent else self.grants
            # Completion acknowledgments take precedence over repair traffic.
            done_key = next((k for k in queue if k[0] == DONE), None)
            if done_key is None:
                (kind, key, seq), indices = queue.popitem(last=False)
            else:
                kind, key, seq = done_key
                indices = queue.pop(done_key)
            state = self.receiving.get(key)
            if kind == DONE:
                total, n = self.complete[key]
                packet = _packet(DONE, key[1], total, arg1=n)
                if total <= SMALL_BATCH_BYTES:
                    candidates = {k[1][1]: k for k in self.urgent
                                  if k[0] == DONE and k[1][0] == key[0]
                                  and k[1][1] > key[1] and self.complete[k[1]][0] == total}
                    if candidates:
                        stride = min(candidates) - key[1]
                        ids = [key[1]]
                        while len(ids) < MAX_BATCH_COUNT and key[1] + len(ids)*stride in candidates:
                            ids.append(key[1] + len(ids)*stride)
                        if len(ids) > 1:
                            for i in ids[1:]:
                                del self.urgent[candidates[i]]
                            packet = _packet(BATCH_DONE, key[1], total, len(ids), stride)
            elif state is None:
                continue
            elif kind == GRANT:
                now = self.now()
                if state.first_grant_at is None:
                    state.first_grant_at = now
                elif state.grant_end <= state.grant_sent_end and not state.chunks:
                    # Do not learn an RTT from retransmitted control traffic.
                    state.rtt_sampled = True
                if state.grant_end > state.grant_sent_end:
                    state.grant_batches.append((state.grant_sent_end, state.grant_end, now))
                    state.grant_sent_end = state.grant_end
                delay_us = int(max(0, now - state.echo_received_at) * 1_000_000) if state.echo_token else 0
                body = FEEDBACK.pack(state.echo_token, min(0xFFFFFFFF, delay_us))
                packet = _packet(GRANT, state.msg_id, state.total,
                                 state.received_bytes, state.grant_end, body)
                state.feedback_count = 0
                self.feedback_pending.discard(key)
                if not self.feedback_pending:
                    self.cancel_timer("feedback")
            else:
                # A fragment may have arrived while this control was paced.
                missing = [i for i in indices if i < state.grant_end and i not in state.chunks]
                if not missing:
                    continue
                body = struct.pack(f"!{len(missing)}I", *missing)
                packet = _packet(REPAIR, state.msg_id, state.total, seq, len(missing), body)
            # Observed contenders, not a future workload or application round.
            active = sum(self.now()-at <= .5 for at in self.active_sources.values())
            compact = len(packet) == SHORT_HEADER.size
            share = max(1, 100 // max(1, active)) if compact or (packet[0] & 15) in (GRANT, DONE, BATCH_DONE) else 0
            if packet[0] not in (SHORT_STATUS_TAG, SHORT_REPAIR_TAG):
                packet = bytes([share]) + packet[1:] if compact else packet[:1] + bytes([share]) + packet[2:]
            self.send_datagram(packet, to=key[0])
            self.next_tx = self.now() + 8 * (len(packet) + 28) / CONTROL_BPS
            break
        if self.urgent or self.grants:
            self.set_timer("control", max(0.0, self.next_tx - self.now()))

    def _repair(self, state, force=False):
        now = self.now()
        if now < state.repair_at:
            return
        timing = self.timing[state.addr]
        idle_wait = timing.idle_wait
        if state.large and not state.chunks and timing.srtt is None:
            idle_wait = max(idle_wait, INITIAL_RTO_S)
        if force or now - max(state.last_new, state.last_grant) >= idle_wait:
            if state.large:
                # A fresh grant may still be travelling to the sender. A STATUS
                # is not proof that every newly authorized fragment was lost.
                missing = [i for i in range(state.initial_end) if i not in state.chunks and (now - state.last_new >= idle_wait or i in state.gaps and now - state.gaps[i] >= max(timing.gap_wait, .1))]
                missing += [i for start, end, sent_at in state.grant_batches
                            if now - sent_at >= idle_wait
                            for i in range(start, end) if i not in state.chunks]
            else:
                missing = [i for i in range(state.grant_end) if i not in state.chunks]
        else:
            missing = [i for i, since in state.gaps.items()
                       if now - since >= max(timing.gap_wait, .1 if i < state.initial_end and timing.srtt is None else 0)]
        if not missing:
            return
        for key in list(self.urgent):
            if key[0] == REPAIR and key[1] == state.key:
                del self.urgent[key]
        state.repair_requested.update(missing)
        state.repair_interval = max(state.repair_interval, idle_wait)
        for start in range(0, len(missing), MAX_REPAIR_INDICES):
            state.repair_seq = (state.repair_seq + 1) & 0xFFFFFFFF or 1
            self._control(REPAIR, state.key, state.repair_seq,
                          missing[start:start + MAX_REPAIR_INDICES])
        state.repair_at = now + state.repair_interval
        state.repair_interval = min(1.0, state.repair_interval * 1.5)

    def on_datagram(self, data, addr):
        packet = _decode(data)
        if packet is None:
            return
        kind, msg_id, total, a, b, body = packet
        if kind in (DATA, BATCH_DATA, STATUS, REQUEST):
            self.active_sources[tuple(addr)] = self.now()
        if kind == BATCH_DATA:
            # Every payload byte is in this received datagram. Validate all
            # identities before applying any part of a batch.
            for i in range(a):
                key = tuple(addr), msg_id + i*b
                if key in self.complete and self.complete[key][0] != total:
                    return
                if key in self.receiving and self.receiving[key].total != total:
                    return
            for i in range(a):
                self.on_datagram(_packet(DATA, msg_id+i*b, total, 0, 1,
                                         body[i*total:(i+1)*total]), addr)
            return
        if kind not in (REQUEST, DATA, STATUS):
            return
        key = tuple(addr), msg_id
        if key in self.complete:
            if total == self.complete[key][0]:
                self._control(DONE, key)
            return
        state = self.receiving.get(key)
        if state is not None and total != state.total:
            return
        if state is None:
            if kind == DATA and a >= min(_segments(total), INITIAL_SEGMENTS):
                return  # Only the bounded initial prefix may create state.
            state = self._new(addr, msg_id, total)
        if kind in (REQUEST, STATUS):
            if state.large:
                self._wait(state)
                if state.grant_end:
                    self._control(GRANT, key)
            if kind == STATUS or not state.large:
                self._repair(state, force=True)
            return
        if a >= state.grant_end or a in state.chunks:
            return
        timing = self.timing[state.addr]
        if state.first_grant_at is not None and not state.rtt_sampled:
            elapsed = self.now() - state.first_grant_at
            if a not in state.repair_requested:
                if a == state.initial_end:
                    timing.observe_rtt(elapsed)
                    state.rtt_sampled = True
                elif not state.chunks and elapsed <= INITIAL_RTO_S:
                    # A prompt first response bounds reordering wait; a late
                    # response after an outage must not inflate all timers.
                    timing.observe_rtt(elapsed)
        since = state.gaps.get(a)
        if since is not None and a not in state.repair_requested:
            timing.observe_reorder(self.now() - since)
        state.chunks[a] = body
        state.received_bytes += len(body)
        state.echo_token = b
        state.echo_received_at = self.now()
        state.feedback_count += 1
        state.last_new = self.now()
        if a > state.highest_seen:
            for index in range(state.highest_seen + 1, a):
                if index not in state.chunks:
                    state.gaps.setdefault(index, self.now())
            state.highest_seen = a
        state.gaps.pop(a, None)
        state.repair_interval = timing.idle_wait
        if state.large:
            if a >= state.initial_end:
                self.reserved -= 1
            self._wait(state)
        if len(state.chunks) == state.n:
            payload = b"".join(state.chunks[i] for i in range(state.n))
            if not self.deliver(msg_id, payload):
                raise ValueError("assembled message was rejected by deliver()")
            self.complete[key] = (state.total, state.n)
            del self.receiving[key]
            if not any(s.large for s in self.receiving.values()):
                self.shared_backlog = False
                self.paced_grants = False
                self.next_grant = self.now()
            self.grants.pop((GRANT, key, 0), None)
            self.feedback_pending.discard(key)
            if not self.feedback_pending:
                self.cancel_timer("feedback")
            for control in list(self.urgent):
                if control[0] == REPAIR and control[1] == key:
                    del self.urgent[control]
            self._control(DONE, key)
            if not self.receiving:
                self.cancel_timer("repair")
        elif state.n > 1:
            # Fully authorized short messages still need early progress/share
            # feedback when a backlog would otherwise remain at the start rate.
            if state.feedback_count >= FEEDBACK_EVERY:
                self._control(GRANT, key)
            else:
                self.feedback_pending.add(key)
                if not self.timer_pending("feedback"):
                    self.set_timer("feedback", FEEDBACK_DELAY_S)

    def on_timer(self, name):
        if name == "allocate":
            self._allocate()
        elif name == "control":
            self._send_control()
        elif name == "feedback":
            pending = self.feedback_pending
            self.feedback_pending = set()
            for key in sorted(pending):
                if key in self.receiving:
                    self._control(GRANT, key)
        elif name == "repair":
            for state in list(self.receiving.values()):
                self._repair(state)
            if self.receiving:
                self.set_timer("repair", SCAN_S)


SENDER, RECEIVER = GrantFlowSender, GrantFlowReceiver
