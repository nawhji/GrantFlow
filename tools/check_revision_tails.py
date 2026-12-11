"""Repeat the two largest observed loss-tail regressions without tuning code."""
import concurrent.futures
import copy
import hashlib
import json
import multiprocessing
from pathlib import Path
import shutil
import sys
import time


def main():
    repo=Path.cwd();sys.path.insert(0,str(repo));sys.path.insert(0,str(repo/'tools'))
    import validate_grantflow_broad as c
    from transportlab.trace import build_trace,trace_hash
    parent=repo/'runs/grantflow-revision-validation';root=parent/'loss-tail-confirmation'
    root.mkdir(exist_ok=True);(root/'protocols').mkdir(exist_ok=True);(root/'workloads').mkdir(exist_ok=True)
    for v in ('before','after'):shutil.copyfile(parent/'protocols'/f'{v}.py',root/'protocols'/f'{v}.py')
    cases=[];hosts=[f'{role}{i}' for role in ('sender','receiver') for i in range(9)]
    manifest={x['case']:x for x in json.loads((parent/'manifest.json').read_text())}
    for name in ('1798-random_interactions-3700752592ee','1284-distribution-89d97aedf1d8'):
        template=manifest[name]
        for seed in [template['seed']]+list(range(101,120)):
            item=copy.deepcopy(template);card=item['card'];card['seed']=seed
            item['case']=f'{name}-seed{seed}';card['id']=item['case'];item['seed']=seed
            item['family']='loss_tail_confirmation'
            item['fingerprint']=trace_hash(build_trace(card,hosts));cases.append(item)
            (root/'workloads'/(item['case']+'.yaml')).write_text(json.dumps(card,indent=2))
    (root/'manifest.json').write_text(json.dumps(cases,indent=2))
    (root/'method.json').write_text((parent/'method.json').read_text())
    started=time.monotonic();pairs=[]
    with concurrent.futures.ProcessPoolExecutor(max_workers=4,mp_context=multiprocessing.get_context('spawn'),initializer=c.init_worker,initargs=(str(repo),)) as pool:
        for result in pool.map(c.run_case,[(str(root),case) for case in cases]):pairs.append(result)
    s=c.export(root,cases,pairs,started,final=True)
    for name in ('1798-random_interactions-3700752592ee','1284-distribution-89d97aedf1d8'):
        selected=[p for p in pairs if p['case'].startswith(name)]
        print(json.dumps(dict(case=name,seeds=len(selected),before_mean_ms=sum(p['rows'][0]['completion_ms'] for p in selected)/len(selected),after_mean_ms=sum(p['rows'][1]['completion_ms'] for p in selected)/len(selected),faster=sum(p['improvement_pct']>1 for p in selected),slower=sum(p['improvement_pct'] < -1 for p in selected))),flush=True)
    print('errors',s['errors'],flush=True)

if __name__=='__main__':main()
