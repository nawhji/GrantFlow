"""Native Datacenter acceptance: official card and unseen seeds, unchanged thresholds."""
import argparse,json,copy,os,concurrent.futures,multiprocessing,sys,hashlib
from pathlib import Path
import yaml
REPO=Path(__file__).resolve().parent.parent
def work(task):
 root,name,card,seed=task
 os.chdir(REPO)
 sys.path.insert(0,str(REPO))
 from transportlab.orchestrator import run_trial
 root=Path(root);path=root/'workloads'/f'{name}.yaml';path.write_text(json.dumps(card))
 r=run_trial('datacenter',str(path),str(root/'protocol.py'),root/'trials'/name,runner_kind='ns3',seed=seed)
 checked=r['requirements']['checked'];needed={'reliability.min_ratio','overhead.max_ratio','step_slowdown.mean_max'}
 return dict(case=name,seed=seed,status=r['status'],offered=r['metrics']['reliability']['offered'],delivered=r['metrics']['reliability']['delivered'],corrupt=r['metrics']['reliability']['corrupt'],overhead=r['metrics']['overhead']['ratio'],slowdown=r['scenario_specific'].get('steps',{}).get('slowdown',{}).get('mean'),passed=needed<=checked.keys() and all(checked[k]['met'] for k in needed),failed=[k for k in needed if k not in checked or not checked[k]['met']])
def main():
 a=argparse.ArgumentParser();a.add_argument('--candidate',required=True);a.add_argument('--out',required=True);args=a.parse_args();root=Path(args.out).resolve();root.mkdir(parents=True,exist_ok=True);(root/'workloads').mkdir(exist_ok=True)
 (root/'protocol.py').write_bytes(Path(args.candidate).read_bytes());official=yaml.safe_load((REPO/'scenarios/datacenter/workloads/basic_workload.yaml').read_text());cases=[]
 for seed in [11,29,71]:
  for label,size,burst in [('official',1400,5600),('boundary',1453,5812),('medium',32000,128000),('large',128000,128000),('bulk',1000000,1000000)]:
   for fault in ['clean','loss1','loss5','loss5_outage']:
    card=copy.deepcopy(official);name=f'{label}-{fault}-seed{seed}';card.update(id=name,seed=seed,drain_s=12)
    card['flows'][0].update(msg_bytes=size,burst_bytes=burst,rounds=2,period_s=6,deadline_s=10)
    if fault!='clean':card['events']=[dict(kind='loss_burst',target='rack*-spine',t_s=.95,duration_s=28,loss_pct=1 if fault=='loss1' else 5)]
    if fault=='loss5_outage':card['events'].append(dict(kind='blackout',target='rack1-receiver4',t_s=1.12,duration_s=.3))
    cases.append((str(root),name,card,seed))
 with concurrent.futures.ProcessPoolExecutor(max_workers=2,mp_context=multiprocessing.get_context('spawn')) as pool:rows=list(pool.map(work,cases))
 s=dict(protocol_sha256=hashlib.sha256((root/'protocol.py').read_bytes()).hexdigest(),criteria={'reliability':1,'slowdown_max':2.5,'overhead_max':1.3},total=len(rows),passed=sum(r['passed'] for r in rows),rows=rows)
 (root/'acceptance.json').write_text(json.dumps(s,indent=2));print(json.dumps({k:v for k,v in s.items() if k!='rows'}),flush=True)
if __name__=='__main__':main()
