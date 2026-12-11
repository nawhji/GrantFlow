"""Deterministic callback-level packet fault injection; separate from ns-3 timing."""
import argparse
from collections import Counter
import hashlib
import importlib.util
import json
from pathlib import Path
import random
import sys
import time
import traceback


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo',type=Path,default=Path.cwd())
    parser.add_argument('--campaign',type=Path,required=True)
    parser.add_argument('--cases',type=int,default=512)
    args=parser.parse_args();repo=args.repo.resolve();campaign=args.campaign.resolve()
    sys.path.insert(0,str(repo))
    from transportlab.protocols import load_module
    spec=importlib.util.spec_from_file_location('grantflow_fault_network',repo/'tests/test_grantflow.py')
    harness=importlib.util.module_from_spec(spec);spec.loader.exec_module(harness)
    versions={v:load_module(str(campaign/'protocols'/f'{v}.py'),module_name=f'fuzz_{v}')[0]
              for v in ('before','after')}
    out=campaign/'packet-faults';out.mkdir(exist_ok=True)
    manifest=[]
    for seed in range(args.cases):
        rng=random.Random(168_000+seed)
        ns=rng.randint(1,8);nr=rng.randint(1,3)
        offered=[]
        for i in range(rng.randint(1,12)):
            size=rng.choice([0,1,1451,1452,1453,2904,2905,47916,64000,256000,800000])
            offered.append(dict(msg_id=i,size=size,sender=rng.randrange(ns),receiver=rng.randrange(nr),
                                offered_s=rng.choice([0,0,.01,.1,.5])))
        manifest.append(dict(seed=seed,senders=ns,receivers=nr,
            packet_loss=rng.choice([0,.01,.05,.1,.2]),duplicate_probability=rng.choice([0,.1,.3]),
            base_delay=rng.choice([.005,.025,.05,.1]),jitter=rng.choice([0,.01,.05,.15]),
            blackout_receiver=f'receiver{rng.randrange(nr)}',blackout_start=rng.choice([.05,.15,.5]),
            blackout_duration=rng.choice([0,.05,.3,1]),messages=offered))
    (out/'manifest.json').write_text(json.dumps(manifest,indent=2))
    records=[];started=time.monotonic()
    for index,case in enumerate(manifest,1):
        for version,protocol in versions.items():
            harness.protocol=protocol
            attempts=Counter()
            def policy(event):
                key=(event.src,event.dst,event.kind,event.msg_id,event.index)
                attempt=attempts[key];attempts[key]+=1
                identity=repr((case['seed'],key,attempt)).encode()
                rng=random.Random(int.from_bytes(hashlib.sha256(identity).digest()[:8],'big'))
                if (case['blackout_start'] <= event.time < case['blackout_start']+case['blackout_duration']
                    and case['blackout_receiver'] in (event.src,event.dst)):
                    return []
                if rng.random()<case['packet_loss']:return []
                delay=case['base_delay']+rng.uniform(0,case['jitter'])
                delays=[delay]
                if rng.random()<case['duplicate_probability']:
                    delays.append(delay+rng.uniform(.001,.5))
                return delays
            network=harness.Network(senders=case['senders'],receivers=case['receivers'],policy=policy)
            for offer in case['messages']:
                kwargs={k:v for k,v in offer.items() if k!='offered_s'}
                network.later(offer['offered_s'],lambda kw=kwargs:network.offer(**kw))
            error=None
            try:network.run(until=60)
            except Exception:error=traceback.format_exc()
            row=dict(seed=case['seed'],version=version,passed=error is None,
                     messages=len(case['messages']),datagrams=len(network.sent),
                     final_time=network.time,error=error)
            records.append(row)
            if error:
                (out/f'failure-{case["seed"]}-{version}.json').write_text(json.dumps(dict(
                    config=case,result=row,packets=[vars(e) for e in network.sent]),indent=2))
        if index%32==0:
            print(json.dumps(dict(cases=index,trials=len(records),failures=sum(not r['passed'] for r in records),seconds=round(time.monotonic()-started,1))),flush=True)
            (out/'results.json').write_text(json.dumps(records,indent=2))
    (out/'results.json').write_text(json.dumps(records,indent=2))
    summary=dict(cases=len(manifest),trials=len(records),
        versions={v:dict(passed=sum(r['passed'] for r in records if r['version']==v),
                        failed=sum(not r['passed'] for r in records if r['version']==v)) for v in versions},
        total_datagrams=sum(r['datagrams'] for r in records),
        seconds=round(time.monotonic()-started,1),
        tested='Exact delivery, no duplicate delivery, datagram size, grant authorization, reservation accounting, and eventual completion under loss, duplication, reordering and finite packet suppression windows.',
        limitations='Callback-level fake network with a 60-second simulated horizon. Timing is not an ns-3 performance result. Suppression applies at send time; physical in-flight drops are covered separately by ns-3.')
    (out/'summary.json').write_text(json.dumps(summary,indent=2));print(json.dumps(summary,indent=2),flush=True)

if __name__=='__main__':main()
