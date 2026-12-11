"""Replay frozen pre-existing workloads against an improved protocol.

Baseline results are reused only after their frozen protocol bytes match the
pre-change protocol. The candidate runs anew for every case. Old artifacts and
production protocol.py are never overwritten by this validation script.
"""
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
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--repo',type=Path,default=Path.cwd())
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--candidate',type=Path,required=True)
    p.add_argument('--workers',type=int,default=4)
    args=p.parse_args();repo=args.repo.resolve();root=args.out.resolve()
    sys.path.insert(0,str(repo/'tools'))
    import validate_grantflow_broad as campaign
    sources=[repo/'runs/grantflow-architecture-audit']
    root.mkdir(parents=True,exist_ok=True);(root/'protocols').mkdir(exist_ok=True)
    before=sources[0]/'protocols/after.py'
    for version,source in [('before',before),('after',args.candidate.resolve())]:
        target=root/'protocols'/f'{version}.py'
        if target.exists():assert target.read_bytes()==source.read_bytes(), 'Use a new output folder for changed code'
        else:shutil.copyfile(source,target)
    cases=[]
    for source in sources:
        assert (source/'protocols/after.py').read_bytes()==before.read_bytes()
        incoming=json.loads((source/'manifest.json').read_text())
        for case in incoming:
            cached=root/'trials'/case['case']/'before'
            if not cached.exists():
                cached.parent.mkdir(parents=True,exist_ok=True)
                shutil.copytree(source/'trials'/case['case']/'after',cached)
        cases.extend(incoming)
    manifest=root/'manifest.json';content=json.dumps(cases,indent=2)
    if manifest.exists():assert manifest.read_text()==content
    manifest.write_text(content)
    cards=root/'workloads';cards.mkdir(exist_ok=True)
    for c in cases:(cards/(c['case']+'.yaml')).write_text(json.dumps(c['card'],indent=2))
    method=json.loads((sources[0]/'method.json').read_text())
    method.update(protocol_hashes={v:hashlib.sha256((root/'protocols'/f'{v}.py').read_bytes()).hexdigest() for v in ('before','after')},
        comparison_trials=2*len(cases),new_candidate_ns3_trials=len(cases),reused_baseline_ns3_trials=len(cases),
        baseline_sources=[str(p) for p in sources],revision_order=['Explicit v3 wire format and homogeneous batch records','Bounded initial DATA with per-destination pacing','Receiver grants account scheduled fragments only','Aggregate completion acknowledgments','Observed source-share advice with expiry','Positive pacing waits respect nanosecond simulator resolution','Short multi-fragment messages return progress before completion','Preserve exact-byte reconstruction and selective repair'],wire_version=3)
    (root/'method.json').write_text(json.dumps(method,indent=2))
    print(f'Replaying {len(cases)} candidate trials; {len(cases)} baseline trials reused after source-byte verification.',flush=True)
    pairs=[];started=time.monotonic()
    with concurrent.futures.ProcessPoolExecutor(max_workers=args.workers,mp_context=multiprocessing.get_context('spawn'),initializer=campaign.init_worker,initargs=(str(repo),)) as pool:
        futures=[pool.submit(campaign.run_case,(str(root),c)) for c in cases]
        for future in concurrent.futures.as_completed(futures):
            pairs.append(future.result())
            if len(pairs)%40==0:
                s=campaign.export(root,cases,pairs,started)
                print(json.dumps({k:s[k] for k in ('completed','faster','within_1pct','slower','wall_seconds')}),flush=True)
    s=campaign.export(root,cases,pairs,started,final=True)
    print('REPLAY FINISHED '+json.dumps({k:s[k] for k in ('completed','trials_completed','faster','within_1pct','slower','variants','errors','wall_seconds')}),flush=True)

if __name__=='__main__':main()
