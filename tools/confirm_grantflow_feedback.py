"""Confirm isolated throughput and shared-link behavior with multiple seeds."""
import argparse
import concurrent.futures
import hashlib
import json
import multiprocessing
from pathlib import Path
import shutil
import statistics
import sys
import time


def main():
    repo=Path.cwd();sys.path.insert(0,str(repo));sys.path.insert(0,str(repo/'tools'))
    import validate_grantflow_broad as c
    from transportlab.trace import build_trace,trace_hash
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--campaign',type=Path,default=Path('runs/grantflow-feedback-validation'))
    parent=parser.parse_args().campaign.resolve();root=parent/'confirmation'
    root.mkdir(exist_ok=True);(root/'protocols').mkdir(exist_ok=True);(root/'workloads').mkdir(exist_ok=True)
    for v in ('before','after'):shutil.copyfile(parent/'protocols'/f'{v}.py',root/'protocols'/f'{v}.py')
    hosts=[f'{role}{i}' for role in ('sender','receiver') for i in range(9)]
    cases=[]
    for shape,size in [('incast',8000000),('permutation',3000000),('late_competition',8000000),('late_same_receiver',8000000)]:
        for seed in range(1,11):
            if shape in ('late_competition','late_same_receiver'):
                flows=c.flows_for('incast',size,1,rounds=1)
                for src,dst in [(1,5),(2,6 if shape=='late_competition' else 5)]:
                    flows.append(dict(pattern='incast',src=f'sender{src}',dst=f'receiver{dst}',start_s=1.7,rounds=1,period_s=3,burst_bytes=size,msg_bytes=size,direction='allreduce',deadline_s=25))
            else:flows=c.flows_for(shape,size,1 if shape=='incast' else 8)
            card=dict(seed=seed,drain_s=30,flows=flows,events=[])
            digest=hashlib.sha256(json.dumps(card,sort_keys=True).encode()).hexdigest()[:12]
            name=f'{shape}-{seed}-{digest}';card['id']=name
            trace=build_trace(card,hosts)
            case=dict(case=name,family='rate_confirmation',shape=shape,size_bytes=size,senders=len({m.src for m in trace}),fault='clean',seed=seed,options={},offered_bytes=sum(m.size for m in trace),offered_messages=len(trace),fingerprint=trace_hash(trace),card=card,expected_unreachable=False)
            cases.append(case);(root/'workloads'/(name+'.yaml')).write_text(json.dumps(card,indent=2))
    (root/'manifest.json').write_text(json.dumps(cases,indent=2));(root/'method.json').write_text((parent/'method.json').read_text())
    pairs=[];started=time.monotonic()
    with concurrent.futures.ProcessPoolExecutor(max_workers=2,mp_context=multiprocessing.get_context('spawn'),initializer=c.init_worker,initargs=(str(repo),)) as pool:
        for result in pool.map(c.run_case,[(str(root),x) for x in cases]):pairs.append(result)
    summary=c.export(root,cases,pairs,started,final=True)
    grouped={}
    for shape in {p['shape'] for p in pairs}:
        selected=[p for p in pairs if p['shape']==shape]
        grouped[shape]=dict(seeds=len(selected),before_mean_ms=statistics.mean(p['rows'][0]['completion_ms'] for p in selected),after_mean_ms=statistics.mean(p['rows'][1]['completion_ms'] for p in selected),after_queue_drops=sum(p['rows'][1]['drops']['queue_drops'] for p in selected),all_delivered=all(p['comparison_complete'] for p in selected))
    (root/'confirmed.json').write_text(json.dumps(grouped,indent=2))
    print(json.dumps(grouped,indent=2),flush=True);print('Errors:',summary['errors'],flush=True)

if __name__=='__main__':main()
