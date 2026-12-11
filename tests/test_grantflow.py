"""Deterministic packet-loss tests for the public GrantFlow callbacks."""

import heapq
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
from transportlab.protocols import load_module

protocol, _ = load_module(str(REPO / "protocol.py"), module_name="grantflow_under_test")


class Network:
    def __init__(self, senders=1, receivers=1, policy=None):
        self.time = 0.0
        self.serial = 0
        self.events = []
        self.expected = {}
        self.deliveries = Counter()
        self.sent = []
        self.policy = policy
        self.hosts = {}
        for role, count, cls in [("sender", senders, protocol.SENDER),
                                 ("receiver", receivers, protocol.RECEIVER)]:
            for i in range(count):
                name = f"{role}{i}"
                host = cls.__new__(cls)
                host.name = name
                host.seed = 7
                host.peers = {f"receiver{j}": (f"receiver{j}", 9000) for j in range(receivers)} if role == "sender" else {
                    f"sender{j}": (f"sender{j}", 9000) for j in range(senders)}
                timers = {}
                host.now = lambda: self.time
                host.timer_pending = lambda key, ts=timers: key in ts
                host.cancel_timer = lambda key, ts=timers: ts.pop(key, None)
                host.log = lambda *args: None

                def timer(key, delay, h=host, ts=timers):
                    token = object()
                    ts[key] = token

                    def fire():
                        if ts.get(key) is token:
                            del ts[key]
                            h.on_timer(key)
                    self.later(delay, fire)
                host.set_timer = timer
                host.send_datagram = lambda data, to=None, h=host: self.send(h, data, to)

                def deliver(msg_id, payload, dest=name):
                    assert bytes(payload) == self.expected[dest, msg_id]
                    self.deliveries[dest, msg_id] += 1
                    assert self.deliveries[dest, msg_id] == 1
                    return True
                host.deliver = deliver
                host.delivered = lambda msg_id, dest=name: bool(self.deliveries[dest, msg_id])
                self.hosts[name] = host
                host.on_start()

    def later(self, delay, callback):
        assert delay >= 0
        self.serial += 1
        heapq.heappush(self.events, (self.time + delay, self.serial, callback))

    def offer(self, msg_id, size, sender=0, receiver=0):
        payload = bytes((i * 37 + msg_id) % 256 for i in range(size))
        dst = f"receiver{receiver}"
        self.expected[dst, msg_id] = payload
        msg = SimpleNamespace(msg_id=msg_id, size=size, payload=payload, dst=dst,
                              deadline_s=None, offered_s=self.time)
        self.hosts[f"sender{sender}"].on_app_data(msg)

    def send(self, host, data, to):
        assert len(data) <= 1472
        destination = to if isinstance(to, str) else to[0]
        decoded = protocol._decode(data)
        assert decoded is not None
        kind, msg_id, total, a, b, body = decoded
        event = SimpleNamespace(src=host.name, dst=destination, kind=kind,
                                msg_id=msg_id, index=a, total=total,
                                n=b, time=self.time, number=len(self.sent))
        if kind == protocol.DATA and total > protocol.SEGMENT_BYTES:
            assert a < host.messages[msg_id].grant_end
        self.sent.append(event)
        delays = self.policy(event) if self.policy else [0.05]
        for delay in delays:
            self.later(delay, lambda p=bytes(data), d=destination, src=host.name:
                       self.hosts[d].on_datagram(p, (src, 9000)))

    def run(self, until=20):
        events = 0
        while self.events and self.events[0][0] <= until:
            self.time, _, callback = heapq.heappop(self.events)
            callback()
            events += 1
            assert events < 200000, "event loop did not become idle"
            for name, host in self.hosts.items():
                if name.startswith("receiver"):
                    reservation = sum(s.grant_end - min(s.n, getattr(protocol, "INITIAL_SEGMENTS", 0)) - sum(i >= min(s.n, getattr(protocol, "INITIAL_SEGMENTS", 0)) for i in s.chunks) for s in host.receiving.values() if s.large)
                    assert host.reserved == reservation
                    assert 0 <= reservation <= protocol.GRANT_BUDGET
        assert set(self.deliveries) == set(self.expected)
        assert all(v == 1 for v in self.deliveries.values())
        assert all(not h.messages for n, h in self.hosts.items() if n.startswith("sender"))
        assert all(not h.receiving for n, h in self.hosts.items() if n.startswith("receiver"))


@pytest.mark.parametrize("size", [0, 1, 1452, 1453, 2904, 4000, 3_000_000])
def test_boundaries_and_multiple_grant_windows(size):
    network = Network()
    network.offer(42, size)
    network.run()
    if size <= protocol.SEGMENT_BYTES:
        assert not any(e.kind in (protocol.REQUEST, protocol.GRANT) for e in network.sent)


@pytest.mark.parametrize("kind", [protocol.GRANT, protocol.DATA,
                                  protocol.REPAIR, protocol.STATUS, protocol.DONE])
def test_lost_control_or_data_packet(kind):
    dropped = Counter()

    def policy(event):
        # Ensure REPAIR and STATUS are exercised, rather than just waiting for
        # a packet type that never occurs on a loss-free exchange.
        drop = event.kind == kind
        if kind == protocol.REPAIR:
            drop |= event.kind == protocol.DATA and event.index == 1
        if kind == protocol.STATUS:
            drop |= event.kind == protocol.DONE
        key = event.kind, event.index if event.kind == protocol.DATA else 0
        if drop and not dropped[key]:
            dropped[key] += 1
            return []
        return [0.05]

    network = Network(policy=policy)
    network.offer(1, 400000)
    network.run()
    assert any(k[0] == kind for k in dropped)


def test_last_fragment_loss_is_repaired_selectively():
    dropped = False

    def policy(event):
        nonlocal dropped
        if event.kind == protocol.DATA and event.index == 2 and not dropped:
            dropped = True
            return []
        return [0.05]

    network = Network(policy=policy)
    network.offer(7, 4000)
    network.run()
    counts = Counter(e.index for e in network.sent if e.kind == protocol.DATA)
    assert counts == {0: 1, 1: 1, 2: 2}


def test_duplicates_and_reordering_do_not_change_credit_or_deliver_twice():
    network = Network(policy=lambda event: [0.03 + (event.number % 5) * 0.02, 0.55])
    for i, size in enumerate([1400, 1453, 10000]):
        network.offer(i, size)
    network.run()


def test_waiting_for_one_receiver_does_not_block_another():
    network = Network(receivers=2)
    network.offer(1, 2_000_000, receiver=0)
    network.offer(2, 1400, receiver=1)
    network.run()
    small = next(e.time for e in network.sent if e.kind == protocol.DATA and e.msg_id == 2)
    first_grant = next(e.time for e in network.sent if e.kind == protocol.GRANT)
    assert small < first_grant


def test_many_senders_share_budget_and_survive_repeated_loss(monkeypatch):
    monkeypatch.setattr(protocol, "GRANT_BUDGET", 64)

    def policy(event):
        if event.number % 19 == 7:
            return []
        return [0.03 + (event.number % 3) * 0.02]

    network = Network(senders=8, policy=policy)
    for i in range(8):
        network.offer(i, 120000, sender=i)
    network.run(until=30)


def test_finite_blackout_recovers():
    network = Network(policy=lambda event: [] if .12 <= event.time < .65 else [.05])
    network.offer(1, 2_000_000)
    network.run()


def test_multiple_repair_packets_can_arrive_out_of_order():
    lost = set()

    def policy(event):
        if event.kind == protocol.DATA and event.index < 700 and event.index not in lost:
            lost.add(event.index)
            return []
        if event.kind == protocol.REPAIR:
            return [0.09 if event.n == protocol.MAX_REPAIR_INDICES else 0.02]
        return [0.05]

    network = Network(policy=policy)
    network.offer(1, 2_000_000)
    network.run()
    assert any(e.kind == protocol.REPAIR and e.n == protocol.MAX_REPAIR_INDICES
               for e in network.sent)


def test_malformed_packets_do_not_create_receiver_state():
    network = Network()
    receiver = network.hosts['receiver0']
    for data in [b'', b'x' * 19, b'x' * 1500,
                 protocol._packet(protocol.DATA, 1, 4000, 100, 1, b'bad'),
                 protocol._packet(protocol.GRANT, 1, 4000, 0, 999),
                 protocol._packet(protocol.REPAIR, 1, 4000, 1, 2, b'bad')]:
        receiver.on_datagram(data, ('sender0', 9000))
    assert not receiver.receiving
    assert receiver.reserved == 0


def test_gap_repair_starts_while_later_data_is_still_sending():
    dropped = False

    def policy(event):
        nonlocal dropped
        if event.kind == protocol.DATA and event.index == 0 and not dropped:
            dropped = True
            return []
        return [0.05]

    network = Network(policy=policy)
    network.offer(80, 2_000_000)
    network.run()
    first_repair = next(e.time for e in network.sent if e.kind == protocol.REPAIR)
    last_data = max(e.time for e in network.sent if e.kind == protocol.DATA and e.index > 0)
    assert first_repair < last_data
    assert sum(e.kind == protocol.DATA and e.index == 0 for e in network.sent) == 2


def test_brief_reordering_does_not_trigger_repair():
    def policy(event):
        if event.kind == protocol.DATA and event.index == 0:
            return [0.07]
        return [0.05]

    network = Network(policy=policy)
    network.offer(81, 4000)
    network.run()
    assert not any(e.kind == protocol.REPAIR for e in network.sent)


def test_locally_queued_messages_do_not_probe_before_first_send():
    network = Network()
    for msg_id in range(2000):
        network.offer(msg_id, 1400)
    network.run()
    assert not any(e.kind == protocol.STATUS for e in network.sent)


def test_single_destination_does_not_bypass_shared_link_rate_cap():
    network = Network()
    network.offer(100, 256000)
    network.run()
    events = [e for e in network.sent if e.src == 'sender0']
    for previous, current in zip(events, events[1:]):
        body_size = min(protocol.SEGMENT_BYTES,
                        previous.total - previous.index * protocol.SEGMENT_BYTES) if previous.kind == protocol.DATA else 0
        wire_size = protocol.HEADER.size + body_size + 28
        assert current.time - previous.time >= wire_size * 8 / protocol.SEND_BPS - 1e-9


def test_initial_grants_are_spread_when_multiple_senders_wait():
    network = Network(senders=3)
    for i in range(3):
        network.offer(110+i, 400000, sender=i)
    network.run()
    initial = {}
    for e in network.sent:
        if e.kind == protocol.GRANT:
            initial.setdefault(e.dst, e.time)
    times = sorted(initial.values())
    assert len(times) == 3
    assert times[-1] - times[0] >= 2 * protocol.GRANT_QUANTUM * 1500 * 8 / protocol.GRANT_RATE_BPS - 1e-9


def test_measured_path_delay_prevents_spurious_gap_repair():
    def policy(event):
        return [.15 if event.kind == protocol.DATA and event.index == 0 else .08]
    network = Network(policy=policy)
    network.offer(120, 400000)
    network.run()
    assert not any(e.kind == protocol.REPAIR for e in network.sent)


def test_status_does_not_repair_a_grant_that_is_still_in_flight():
    def policy(event):
        return [.25 if event.kind == protocol.GRANT else .05]
    network = Network(policy=policy)
    network.offer(130, 400000)
    receiver = network.hosts['receiver0']
    network.later(.08, lambda: receiver.on_datagram(
        protocol._packet(protocol.STATUS, 130, 400000), ('sender0', 9000)))
    network.run()
    assert not any(e.kind == protocol.REPAIR and e.time < .15 for e in network.sent)


def test_large_transfer_accelerates_only_after_delivery_feedback():
    network = Network()
    network.offer(200, 3_000_000)
    network.run()
    sender = network.hosts['sender0']
    assert protocol.SEND_BPS < sender.rate_bps <= protocol.MAX_SEND_BPS
    path = next(iter(sender.delivery_paths.values()))
    assert path.samples
    # Receiver batching time is echoed separately, not counted as network RTT.
    assert all(.099 <= rtt <= .101 for _, rtt in path.samples)


def test_missing_progress_feedback_does_not_allow_blind_acceleration():
    network = None
    def policy(event):
        if event.kind == protocol.GRANT and event.index > 0 and event.time < .35:
            return []
        if event.kind == protocol.DATA and event.time < .35:
            assert network.hosts[event.src].rate_bps == protocol.SEND_BPS
        return [.05]
    network = Network(policy=policy)
    network.offer(201, 3_000_000)
    network.run()


def test_duplicate_progress_does_not_create_credit_or_rate_growth():
    network = Network()
    sender = network.hosts['sender0']
    original_send = network.send
    checked = []
    def capture(host, data, to):
        decoded = protocol._decode(data)
        if decoded[0] == protocol.GRANT and decoded[3] > 0:
            def replay(packet=bytes(data), msg_id=decoded[1]):
                state = sender.messages.get(msg_id)
                if state is None:
                    return
                before = state.received_bytes, sender.rate_bps
                sender.on_datagram(packet, ('receiver0', 9000))
                sender.on_datagram(packet, ('receiver0', 9000))
                assert (state.received_bytes, sender.rate_bps) == before
                checked.append(True)
            network.later(.051, replay)
        original_send(host, data, to)
    network.send = capture
    network.offer(202, 3_000_000)
    network.run()
    assert checked


def test_repair_feedback_reduces_an_accelerated_sender():
    network = None
    dropped = False
    def policy(event):
        nonlocal dropped
        if (event.kind == protocol.DATA and not dropped
                and network.hosts[event.src].rate_bps > protocol.SEND_BPS):
            dropped = True
            return []
        return [.05]
    network = Network(policy=policy)
    sender = network.hosts['sender0']
    original_receive = sender.on_datagram
    reduced = []
    def receive(data, addr):
        kind = protocol._decode(data)[0]
        before = sender.rate_bps
        original_receive(data, addr)
        if kind == protocol.REPAIR and before > protocol.SEND_BPS:
            assert protocol.SEND_BPS <= sender.rate_bps < before
            reduced.append(True)
    sender.on_datagram = receive
    network.offer(203, 5_000_000)
    network.run()
    assert dropped and reduced


def test_next_application_burst_starts_at_the_conservative_rate():
    network = Network()
    network.offer(204, 3_000_000)
    network.run()
    sender = network.hosts['sender0']
    assert sender.rate_bps > protocol.SEND_BPS
    network.offer(205, 256000)
    assert sender.rate_bps == protocol.SEND_BPS
    network.run()


def test_invalid_progress_frames_are_rejected():
    assert protocol._decode(protocol._packet(protocol.GRANT, 1, 1453, 1454, 2)) is None
    assert protocol._decode(protocol._packet(protocol.GRANT, 1, 1453, 1, 2, b'bad')) is None
    assert protocol._decode(protocol.HEADER.pack(protocol.VERSION, protocol.DATA, 0, 1, 1452, 0, 0) + b'x'*1452) is None


def test_progress_cannot_acknowledge_bytes_not_yet_sent():
    network = Network()
    network.offer(206, 4000)
    sender = network.hosts['sender0']
    state = sender.messages[206]
    sender._feedback(206, state, 1452)
    assert state.received_bytes == 0
    assert state.grant_end == min(state.n, getattr(protocol, "INITIAL_SEGMENTS", 0))
    assert sender.rate_bps == protocol.SEND_BPS
    network.run()


def test_echo_tokens_wrap_without_zero_or_reusing_a_pending_sample():
    network = Network()
    sender = network.hosts['sender0']
    sender.next_token = 0xFFFFFFFE
    sender.tx_samples[1] = (999, ('receiver0', 9000), 0.0, 0)
    network.offer(207, 4000)
    network.run()
    tokens = [e.n for e in network.sent if e.kind == protocol.DATA]
    assert tokens == [0xFFFFFFFF, 2, 3]


def test_persistent_rate_increase_requires_all_probe_paths():
    network = None
    attempted = []
    def policy(event):
        sender = network.hosts['sender0']
        assert sender.base_rate == protocol.SEND_BPS
        if sender.rate_bps > protocol.SEND_BPS:
            attempted.append(True)
        if (event.kind == protocol.GRANT and event.index > 0
                and event.src == 'receiver1' and sender.probe is not None):
            return []
        return [.05]
    network = Network(receivers=2, policy=policy)
    network.offer(208, 2_000_000, receiver=0)
    network.offer(209, 2_000_000, receiver=1)
    network.run()
    assert attempted


def test_idle_path_history_cannot_authorize_a_probe():
    network = None
    def policy(event):
        sender = network.hosts['sender0']
        if event.src == 'sender0' and event.time < .6:
            assert sender.probe is None
        if event.kind == protocol.DONE and event.src == 'receiver1' and event.time < .7:
            return []
        return [.05]
    network = Network(receivers=2, policy=policy)
    network.offer(230, 5_000_000, receiver=0)
    network.offer(231, 1400, receiver=1)
    sender = network.hosts['sender0']
    sender.delivery_paths[('receiver1', 9000)] = protocol._DeliveryPath()
    sender.delivery_paths[('receiver1', 9000)].observe(-3, .1)
    network.run()


def test_repair_cooldown_uses_the_reporting_path_rtt():
    network = Network()
    network.offer(232, 400000)
    sender = network.hosts['sender0']
    def report():
        path = protocol._DeliveryPath()
        sender.delivery_paths[('receiver0', 9000)] = path
        path.observe(network.time, .35)
        body = protocol.struct.pack('!I', 0)
        sender.on_datagram(protocol._packet(protocol.REPAIR, 232, 400000, 99, 1, body), ('receiver0', 9000))
        assert sender.cooldown_until >= network.time + .7 - 1e-9
    network.later(.13, report)
    network.run()


def test_slowdown_reschedules_a_packet_already_waiting_on_the_fast_timer():
    network = None
    changed = []
    earliest = []
    def policy(event):
        sender = network.hosts['sender0']
        if event.src == 'sender0' and earliest:
            assert event.time >= earliest.pop() - 1e-9
        if (not changed and event.kind == protocol.DATA and sender.rate_bps > protocol.SEND_BPS):
            changed.append(True)
            payload = min(protocol.SEGMENT_BYTES, event.total-event.index*protocol.SEGMENT_BYTES)
            due = event.time + 8*(protocol.HEADER.size+payload+28)/protocol.SEND_BPS
            def slow():
                sender._congestion()
                earliest.append(due)
            network.later(.000005, slow)
        return [.05]
    network = Network(policy=policy)
    network.offer(233, 5_000_000)
    network.run()
    assert changed and not earliest
