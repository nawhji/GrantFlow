"""Independent seed repetitions for regressions discovered in the broad sweep."""
import argparse
import concurrent.futures
import hashlib
import json
import multiprocessing
from pathlib import Path
import shutil
import sys
import time


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo',type=Path,default=Path.cwd())
    parser.add_argument('--parent',type=Path,required=True)
    parser.add_argument('--out',type=Path,required=True)
    parser.add_argument('--workers',type=int,default=2)
    args=parser.parse_args();repo=args.repo.resolve();parent=args.parent.resolve();root=args.out.resolve()
    sys.path.insert(0,str(repo/'tools'))
    sys.path.insert(0,str(repo))
    import validate_grantflow_broad as campaign
    from transportlab.trace import build_trace,trace_hash
    original=json.loads((parent/'manifest.json').read_text())
    def identity(card):
        c=dict(card);c.pop('id',None)
        return json.dumps(c,sort_keys=True,separators=(',',':'))
    seen={identity(c['card']) for c in original}
    faults=campaign.profiles();cases=[]
    combinations=[('permutation',s,'clean') for s in (32000,64000,128000,256000,1000000)]
    combinations += [('ring',s,'clean') for s in (128000,256000)]
    combinations += [(shape,s,'delay50_jitter50') for shape in ('incast','alltoall') for s in (64000,256000)]
    hosts=[f'{role}{i}' for role in ('sender','receiver') for i in range(9)]
    for shape,size,fault in combinations:
        for seed in range(1,21):
            card=dict(seed=seed,drain_s=30,flows=campaign.flows_for(shape,size),events=faults[fault])
            canonical=identity(card)
            if canonical in seen:continue
            seen.add(canonical)
            digest=hashlib.sha256(canonical.encode()).hexdigest()
            name=f'{len(cases)+1:04d}-followup-{digest[:12]}'
            card['id']=name;trace=build_trace(card,hosts)
            cases.append(dict(case=name,family='targeted_followup',shape=shape,size_bytes=size,
                senders=len({m.src for m in trace}),requested_senders=8,fault=fault,seed=seed,
                options={},offered_bytes=sum(m.size for m in trace),offered_messages=len(trace),
                fingerprint=trace_hash(trace),card=card,expected_unreachable=False))
    root.mkdir(parents=True,exist_ok=True)
    (root/'protocols').mkdir(exist_ok=True)
    for version in ('before','after'):
        target=root/'protocols'/f'{version}.py';source=parent/'protocols'/f'{version}.py'
        if target.exists():assert target.read_bytes()==source.read_bytes()
        else:shutil.copyfile(source,target)
    content=json.dumps(cases,indent=2);manifest=root/'manifest.json'
    if manifest.exists():assert manifest.read_text()==content
    manifest.write_text(content)
    cards=root/'workloads';cards.mkdir(exist_ok=True)
    for case in cases:(cards/(case['case']+'.yaml')).write_text(json.dumps(case['card'],indent=2))
    method=json.loads((parent/'method.json').read_text())
    method['followup_note']='Adaptive confirmation of observed regressions. Existing parent case/seed combinations are excluded. Interpret this cohort separately from the initial sweep.'
    (root/'method.json').write_text(json.dumps(method,indent=2))
    print(f'Additional {len(cases)} case/seed combinations, {2*len(cases)} trials; no duplicates of the parent sweep.',flush=True)
    started=time.monotonic();pairs=[]
    with concurrent.futures.ProcessPoolExecutor(max_workers=args.workers,
        mp_context=multiprocessing.get_context('spawn'),initializer=campaign.init_worker,initargs=(str(repo),)) as pool:
        futures=[pool.submit(campaign.run_case,(str(root),case)) for case in cases]
        for future in concurrent.futures.as_completed(futures):
            pairs.append(future.result())
            if len(pairs)%20==0:
                summary=campaign.export(root,cases,pairs,started)
                print(json.dumps({k:summary[k] for k in ('completed','trials_completed','faster','slower','wall_seconds')}),flush=True)
    summary=campaign.export(root,cases,pairs,started,final=True)
    print('FOLLOWUP FINISHED '+json.dumps({k:summary[k] for k in ('completed','trials_completed','faster','within_1pct','slower','wall_seconds')}),flush=True)

if __name__=='__main__':main()
