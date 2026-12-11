"""Karn feedback and guarded compact fanout pacing through actual callbacks."""
import importlib.util
from pathlib import Path
import sys
import pytest
ROOT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(ROOT))
from transportlab.protocols import load_module
p=load_module(str(ROOT/'protocol.py'),module_name='compact_feedback_under_test')[0]
spec=importlib.util.spec_from_file_location('compact_feedback_network',ROOT/'tests/test_grantflow.py')
h=importlib.util.module_from_spec(spec);spec.loader.exec_module(h);h.protocol=p

def waves(times=(0,.5),receivers=6,policy=None,sizes=None,per_receiver=8):
    n=h.Network(receivers=receivers,policy=policy)
    for phase,at in enumerate(times):
        def offer(phase=phase):
            for i in range(receivers):
                for j in range(per_receiver):n.offer(phase*1000+i*per_receiver+j,(sizes or {}).get(phase,1400),receiver=i)
        n.later(at,offer)
    n.run()
    return n

def gaps(n,phase):
    data=[x for x in n.sent if x.kind==p.DATA and phase*1000<=x.msg_id<(phase+1)*1000]
    return [b.time-a.time for a,b in zip(data,data[1:])]

def test_first_burst_keeps_safe_rate_then_clean_feedback_allows_increase():
    n=waves()
    wire=(1400+p.SHORT_HEADER.size+28)*8
    assert gaps(n,0)==pytest.approx([wire/p.SEND_BPS]*47,abs=1e-9)
    assert gaps(n,1)==pytest.approx([wire/(1.25*p.SEND_BPS)]*47,abs=1e-9)
    assert n.hosts['sender0'].rate_bps==p.SEND_BPS

def test_expired_compact_evidence_does_not_accelerate_a_fresh_burst():
    n=waves(times=(0,2.5))
    wire=(1400+p.SHORT_HEADER.size+28)*8
    assert gaps(n,1)==pytest.approx([wire/p.SEND_BPS]*47,abs=1e-9)

@pytest.mark.parametrize('kind',[p.DATA,p.DONE])
def test_ambiguous_retransmit_or_status_does_not_train_one_missing_path(kind):
    dropped=set()
    def policy(event):
        if event.kind==kind and 0<=event.msg_id<8 and event.msg_id not in dropped:
            dropped.add(event.msg_id);return []
        return [.05]
    n=waves(times=(0,.8),policy=policy)
    assert len(dropped)==8
    wire=(1400+p.SHORT_HEADER.size+28)*8
    assert gaps(n,1)==pytest.approx([wire/p.SEND_BPS]*47,abs=1e-9)

def test_queueing_feedback_disables_next_compact_increase():
    def policy(event):
        return [.06 if event.kind==p.DATA and event.msg_id==1000 else .05]
    n=waves(times=(0,.5,.7),policy=policy)
    wire=(1400+p.SHORT_HEADER.size+28)*8
    assert gaps(n,1)==pytest.approx([wire/(1.25*p.SEND_BPS)]*47,abs=1e-9)
    assert gaps(n,2)==pytest.approx([wire/p.SEND_BPS]*47,abs=1e-9)

def test_small_or_batched_acknowledgments_do_not_train_compact_path():
    n=waves(sizes={0:128})
    wire=(1400+p.SHORT_HEADER.size+28)*8
    assert gaps(n,1)==pytest.approx([wire/p.SEND_BPS]*47,abs=1e-9)

def test_fewer_destinations_keep_original_rate_despite_clean_feedback():
    n=waves(receivers=5,per_receiver=10)
    wire=(1400+p.SHORT_HEADER.size+28)*8
    data=[x for x in n.sent if x.kind==p.DATA and 1000<=x.msg_id<2000]
    assert [b.time-a.time for a,b in zip(data,data[1:])]==pytest.approx([wire/p.SEND_BPS]*49,abs=1e-9)


def test_tiny_bursts_keep_safe_rate_even_with_all_six_paths_proven():
    n=waves(per_receiver=1)
    wire=(1400+p.SHORT_HEADER.size+28)*8
    assert len(n.hosts['sender0'].compact_evidence)==6
    assert gaps(n,1)==pytest.approx([wire/p.SEND_BPS]*5,abs=1e-9)
