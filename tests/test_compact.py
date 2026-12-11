"""Compact wire contract tested against the ordinary endpoint callback harness."""
import pytest
from test_grantflow import Network,protocol

@pytest.mark.parametrize('size',[0,1,219,220,255,256,319,320,1452,1453,1467,1468])
def test_compact_and_fragmented_boundaries(size):
    n=Network();n.offer(0xffffffff,size);n.run()
    data=[e for e in n.sent if e.kind==protocol.DATA]
    assert len(data)==(1 if size<=protocol.SHORT_BYTES else 2)

@pytest.mark.parametrize('size',[220,256,319,320,1453,1467])
def test_single_message_wire_cost_meets_overhead_target(size):
    n=Network();wire=[];original=n.send
    def send(host,data,to):
        wire.append(len(data)+28);original(host,data,to)
    n.send=send;n.offer(710,size);n.run()
    assert sum(wire)==size+66
    assert sum(wire)/size<=1.3

def test_zero_length_data_and_completion_have_distinct_prefixes():
    data=protocol._packet(protocol.DATA,17,0,0,1,b'')
    ack=protocol._packet(protocol.DONE,17,0,arg1=1)
    assert len(data)==len(ack)==5 and data[0]!=ack[0]
    assert protocol._decode(data)[0]==protocol.DATA
    assert protocol._decode(ack)[0]==protocol.DONE

def test_compact_ack_cannot_release_a_different_destination():
    n=Network(receivers=2);n.offer(83,1453,receiver=0)
    sender=n.hosts['sender0']
    sender.on_datagram(protocol._packet(protocol.DONE,83,1453,arg1=1),('receiver1',9000))
    assert 83 in sender.messages
    n.run()

def test_full_header_still_rejects_zero_feedback_token():
    packet=protocol.HEADER.pack(protocol.VERSION,protocol.DATA,0,19,1452,0,0)+b'x'*1452
    assert protocol._decode(packet) is None
