"""Safety properties of conditional reservation growth, using public callbacks."""
import importlib.util
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(ROOT))
from transportlab.protocols import load_module
p=load_module(str(ROOT/'protocol.py'),module_name='stage3_isolated_budget_under_test')[0]
spec=importlib.util.spec_from_file_location('stage3_callback_network',ROOT/'tests/test_grantflow.py')
h=importlib.util.module_from_spec(spec)
spec.loader.exec_module(h)
h.protocol=p

def receiver_with_messages():
    network=h.Network(senders=2)
    receiver=network.hosts['receiver0']
    states=[receiver._new((f'sender{i}',9000),i,1_000_000) for i in range(2)]
    return receiver,states

def confirm(state):
    state.rtt_sampled=True
    state.chunks[state.initial_end]=b'x'

def test_no_growth_before_current_messages_return_granted_data():
    receiver,states=receiver_with_messages()
    for timing in receiver.timing.values():
        timing.observe_rtt(.1)
    assert receiver._budget()==p.GRANT_BUDGET//2
    confirm(states[0])
    assert receiver._budget()==p.GRANT_BUDGET//2
    confirm(states[1])
    assert receiver._budget()==p.CONFIRMED_GRANT_BUDGET

def test_prior_round_rtt_cannot_promote_a_new_message():
    receiver,states=receiver_with_messages()
    for state in states: confirm(state)
    assert receiver._budget()==p.CONFIRMED_GRANT_BUDGET
    receiver._new(states[0].addr,99,1_000_000)
    assert receiver._budget()==p.GRANT_BUDGET//2

def test_gap_evidence_returns_to_conservative_admission():
    receiver,states=receiver_with_messages()
    for state in states: confirm(state)
    states[1].gaps[17]=0.0
    assert receiver._budget()==p.GRANT_BUDGET//2
    states[1].gaps.clear()
    assert receiver._budget()==p.CONFIRMED_GRANT_BUDGET

def test_a_prior_repair_in_current_message_blocks_growth():
    receiver,states=receiver_with_messages()
    for state in states: confirm(state)
    states[1].repair_requested.add(17)
    assert receiver._budget()==p.GRANT_BUDGET//2

def test_target_reduction_does_not_revoke_or_duplicate_credit():
    receiver,states=receiver_with_messages()
    for state in states: confirm(state)
    while receiver.reserved<p.CONFIRMED_GRANT_BUDGET:
        receiver._allocate()
    ends=[state.grant_end for state in states]
    reserved=receiver.reserved
    assert reserved==p.CONFIRMED_GRANT_BUDGET
    states[0].gaps[5]=0.0
    assert receiver._budget()<reserved
    receiver._allocate()
    assert [state.grant_end for state in states]==ends
    assert receiver.reserved==reserved

def test_single_source_uses_original_budget():
    receiver,states=receiver_with_messages()
    del receiver.receiving[states[1].key]
    assert receiver._budget()==p.GRANT_BUDGET


def test_overlapping_source_blocks_growth_for_rest_of_busy_period():
    receiver,states=receiver_with_messages()
    for state in states: confirm(state)
    assert receiver._budget()==p.CONFIRMED_GRANT_BUDGET
    extra=receiver._new(states[0].addr,99,1_000_000)
    assert receiver.shared_backlog
    del receiver.receiving[extra.key]
    assert receiver._budget()==p.GRANT_BUDGET//2


def test_overlap_guard_resets_after_large_messages_complete():
    network=h.Network(senders=2)
    network.offer(0,1_000_000,sender=0)
    network.offer(1,1_000_000,sender=0)
    network.offer(2,1_000_000,sender=1)
    receiver=network.hosts['receiver0']
    network.run()
    assert not receiver.receiving
    assert receiver.reserved==0
    assert not receiver.shared_backlog
