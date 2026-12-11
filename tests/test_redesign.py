"""Behavioral tests for explicit batch identities and bounded initial DATA."""
from collections import Counter
import pytest
from test_grantflow import Network, protocol


def test_single_datagram_message_needs_no_permission_round_trip():
    network=Network();network.offer(100,1453);network.run()
    assert not any(e.kind in (protocol.REQUEST,protocol.GRANT) for e in network.sent)
    assert max(e.time for e in network.sent if e.kind==protocol.DATA)<.002


def test_unsolicited_prefix_is_bounded_even_when_grants_are_delayed():
    def policy(event):
        if event.kind==protocol.GRANT:return [.3]
        return [.05]
    network=Network(policy=policy);network.offer(101,256000);network.run()
    early=[e for e in network.sent if e.kind==protocol.DATA and e.time<.3]
    assert len(early)==protocol.INITIAL_SEGMENTS
    assert {e.index for e in early}==set(range(protocol.INITIAL_SEGMENTS))


def test_unknown_message_cannot_start_with_a_scheduled_tail_fragment():
    network=Network();receiver=network.hosts['receiver0'];size=256000
    index=protocol.INITIAL_SEGMENTS
    receiver.on_datagram(protocol._packet(protocol.DATA,102,size,index,1,b'x'*1452),('sender0',9000))
    assert not receiver.receiving and receiver.reserved==0


def test_small_messages_and_done_share_datagrams_without_losing_identities():
    network=Network();packets=[];original=network.send
    def send(host,data,to):
        packets.append(bytes(data));original(host,data,to)
    network.send=send
    for i in range(16):network.offer(1000+3*i,64)
    network.run()
    assert len(packets)==2
    assert [protocol._decode(p)[0] for p in packets]==[protocol.BATCH_DATA,protocol.BATCH_DONE]
    assert sum(len(p)+28 for p in packets)==16*64+2*(protocol.HEADER.size+28)


@pytest.mark.parametrize('kind',[protocol.BATCH_DATA,protocol.BATCH_DONE])
def test_loss_of_a_whole_batch_or_its_ack_recovers_every_member(kind):
    dropped=[]
    def policy(event):
        if event.kind==kind and not dropped:dropped.append(True);return []
        return [.05]
    network=Network(policy=policy)
    for i in range(16):network.offer(2000+i,64)
    network.run()
    assert dropped


def test_duplicate_and_reordered_batches_do_not_deliver_twice():
    network=Network(policy=lambda event:[.03,.5])
    for i in range(24):network.offer(3000+2*i,20)
    network.run()


def test_batching_supports_sparse_ids_empty_payloads_and_multiple_destinations():
    network=Network(receivers=2)
    ids=[2,1000,3,17,65535,2**32-1]
    for i,msg_id in enumerate(ids):network.offer(msg_id,64,receiver=i%2)
    for i,size in enumerate([0,0,20,20,64,64,256,256,1400,1453,2904]):
        network.offer(4000+i,size,receiver=i%2)
    network.run()


def test_truncated_batch_is_rejected_before_any_delivery():
    network=Network();receiver=network.hosts['receiver0']
    packet=protocol._packet(protocol.BATCH_DATA,5000,64,2,1,b'x'*127)
    assert protocol._decode(packet) is None
    receiver.on_datagram(packet,('sender0',9000))
    assert not receiver.complete and not receiver.receiving


def test_conflicting_batch_is_rejected_atomically():
    network=Network();network.offer(6000,64);network.run()
    receiver=network.hosts['receiver0']
    receiver.on_datagram(protocol._packet(protocol.BATCH_DATA,6000,32,2,1,b'x'*64),('sender0',9000))
    assert (('sender0',9000),6001) not in receiver.complete


def test_batch_identity_range_cannot_overflow_uint32():
    packet=protocol._packet(protocol.BATCH_DATA,0xFFFFFFFF,1,2,1,b'xx')
    assert protocol._decode(packet) is None


def test_sender_keeps_all_batch_payloads_until_completion_is_confirmed():
    network=None
    def policy(event):
        if event.kind in (protocol.DONE,protocol.BATCH_DONE) and event.time<.5:return []
        return [.05]
    network=Network(policy=policy)
    for i in range(8):network.offer(7000+i,64)
    def check():
        assert len(network.hosts['sender0'].messages)==8
        assert all(len(s.payload)==64 for s in network.hosts['sender0'].messages.values())
    network.later(.3,check);network.run()


def test_receiver_share_relaxes_initial_pacing_when_only_one_source_is_seen():
    network=Network();network.offer(8000,64);network.run()
    sender=network.hosts['sender0']
    assert sender._initial_rate(('receiver0',9000))==protocol.SEND_BPS


def test_receiver_share_accounts_for_competing_sources_after_completion():
    network=Network(senders=8)
    for i in range(8):network.offer(8100+i,64000,sender=i)
    network.run()
    for i in range(8):
        sender=network.hosts[f'sender{i}']
        rate=sender._initial_rate(('receiver0',9000))
        assert protocol.INITIAL_BPS<=rate<=12_000_000


def test_expired_rate_share_restores_conservative_initial_pacing():
    network=Network();sender=network.hosts['sender0'];addr=('receiver0',9000)
    sender.initial_rates[addr]=(48_000_000,.01)
    sender.last_initial[addr]=(0,1500)
    network.time=.02
    assert sender._initial_rate(addr)==protocol.INITIAL_BPS


def test_rate_advice_is_not_additional_authorization_or_received_data():
    network=Network();network.offer(8200,256000)
    sender=network.hosts['sender0'];state=sender.messages[8200]
    packet=protocol._packet(protocol.GRANT,8200,256000,0,protocol.INITIAL_SEGMENTS)
    fields=list(protocol.HEADER.unpack_from(packet));fields[2]=100
    packet=protocol.HEADER.pack(*fields)+packet[protocol.HEADER.size:]
    sender.on_datagram(packet,('receiver0',9000))
    assert state.grant_end==protocol.INITIAL_SEGMENTS
    assert state.received_bytes==0
    assert sender._initial_rate(('receiver0',9000))==protocol.SEND_BPS
    network.run()


def test_fractional_nanosecond_pacing_does_not_spin_in_a_quantized_simulator():
    import math
    network=Network();original=network.later
    def quantized(delay,callback):
        # ns-3 can truncate sub-nanosecond waits; no positive wait may spin
        # forever at the same simulated timestamp.
        rounded=math.floor(delay*1e9)/1e9
        original(rounded,callback)
    network.later=quantized
    sender=network.hosts['sender0']
    sender.initial_rates[('receiver0',9000)]=(33_000_000,10)
    for i in range(4):network.offer(8300+i,64000)
    network.run()


def test_backlogged_medium_messages_receive_rate_advice_before_completion():
    network=Network()
    for i in range(16):network.offer(8400+i,64000)
    network.run()
    first_progress=min(e.time for e in network.sent if e.kind==protocol.GRANT)
    first_done=min(e.time for e in network.sent if e.kind==protocol.DONE)
    last_done=max(e.time for e in network.sent if e.kind==protocol.DONE)
    assert first_progress < first_done
    assert last_done < .5
