"""Compare frozen GrantFlow protocols with a deterministic ns-3 workload matrix.
Run from the repository root. Times use simulator wire milliseconds.
"""
import argparse,csv,hashlib,json,shutil,sys
from pathlib import Path

def main():
 p=argparse.ArgumentParser(description=__doc__)
 p.add_argument('--out',type=Path,required=True)
 p.add_argument('--baseline',type=Path,default=Path('runs/grantflow-optimization/protocol-before.py'))
 p.add_argument('--candidate',type=Path,default=Path('protocol.py'))
 args=p.parse_args()
 sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
 from transportlab.orchestrator import run_trial
 root=args.out.resolve();root.mkdir(parents=True,exist_ok=True)
 snapshots=root/'protocols';snapshots.mkdir(exist_ok=True)
 versions={}
 for v,source in [('before',args.baseline),('after',args.candidate)]:
  target=snapshots/f'{v}.py'
  if target.exists() and target.read_bytes()!=source.read_bytes():
   raise RuntimeError(f'{target} changed; choose a new output folder')
  if not target.exists():shutil.copyfile(source,target)
  versions[v]=target
 peers=['sender0','sender1','sender2','sender3','sender5','sender6','sender7','sender8']
 events=[dict(t_s=.95,kind='loss_burst',target='rack*-spine',loss_pct=5,duration_s=5.5),dict(t_s=1.12,kind='blackout',target='rack1-receiver4',duration_s=.3)]
 cases=[]
 def add(shape,size,senders,fault,seed=17,mixed=False):
  name=f'{shape}-{size}B-{senders}senders-{fault}-s{seed}'
  flow=dict(pattern='incast',src=peers[:senders] if shape=='incast' else 'sender*',dst='receiver4' if shape=='incast' else 'receiver*',exclude_self=True,direction='allreduce',start_s=1,period_s=3,rounds=2,burst_bytes=size,msg_bytes=size,deadline_s=12)
  flows=[flow]
  if mixed:flows.append(dict(pattern='bulk',src='sender0',dst='receiver4',start_s=1.15,msg_bytes=1400,total_bytes=140000,rate_bps=1_120_000,deadline_s=12))
  card=dict(id=name,seed=seed,drain_s=15,flows=flows,events=events if fault=='loss_blackout' else [])
  cases.append((name,shape,size,senders,fault,seed,card))
 for fault in ('clean','loss_blackout'):
  for size in (1400,1452,1453,64000,256000,1000000):
   for senders in (1,3,6,8):add('incast',size,senders,fault)
  for size in (1400,1453,64000,256000,1000000):add('alltoall',size,9,fault)
  add('mixed',1000000,9,fault,mixed=True)
 for seed in (29,43):
  for size in (64000,1000000):
   for senders in (3,8):add('incast',size,senders,'loss_blackout',seed)
 cards=root/'workloads';cards.mkdir(exist_ok=True)
 rows=[]
 for number,(name,shape,size,senders,fault,seed,card) in enumerate(cases,1):
  workload=cards/(name+'.yaml');workload.write_text(json.dumps(card,indent=2))
  for v,protocol in versions.items():
   out=root/'trials'/name/v;saved=out/'results.json'
   r=json.loads(saved.read_text()) if saved.exists() else run_trial('datacenter',str(workload),str(protocol),out,runner_kind='ns3',seed=seed)
   m=r['metrics'];s=r['scenario_specific'].get('steps',{})
   row=dict(case=name,shape=shape,size_bytes=size,senders=senders,fault=fault,seed=seed,version=v,status=r['status'],reliability=m['reliability']['ratio'],offered=m['reliability']['offered'],delivered=m['reliability']['delivered'],integrity=r['integrity']['ok'],overhead=m['overhead']['ratio'],step_ms=s.get('step_ms',{}).get('mean'),slowdown=s.get('slowdown',{}).get('mean'),latency_p99=m['latency_ms']['p99'],latency_max=m['latency_ms']['max'],requirements_met=r['requirements']['all_met'],fingerprint=r['trace_fingerprint'])
   rows.append(row)
  b,a=rows[-2:];assert b['fingerprint']==a['fingerprint'],name
  delta=100*(1-a['step_ms']/b['step_ms']) if b['step_ms'] else 0
  print(f'{number}/{len(cases)} {name}: {b["step_ms"]:.2f} -> {a["step_ms"]:.2f} ms ({delta:+.1f}%), after pass={a["requirements_met"]}',flush=True)
  (root/'metrics.json').write_text(json.dumps(rows,indent=2))
 def csvwrite(filename,values):
  with (root/filename).open('w',newline='') as f:
   w=csv.DictWriter(f,fieldnames=list(values[0]));w.writeheader();w.writerows(values)
 csvwrite('metrics.csv',rows)
 paired=[]
 for i in range(0,len(rows),2):
  b,a=rows[i:i+2]
  paired.append(dict(case=a['case'],shape=a['shape'],size_bytes=a['size_bytes'],senders=a['senders'],fault=a['fault'],seed=a['seed'],before_ms=b['step_ms'],after_ms=a['step_ms'],improvement_pct=100*(1-a['step_ms']/b['step_ms']),before_pass=b['requirements_met'],after_pass=a['requirements_met']))
 (root/'comparison.json').write_text(json.dumps(paired,indent=2));csvwrite('comparison.csv',paired)
 summary=dict(conditions=len(cases),trials=len(rows),hashes={v:hashlib.sha256(p.read_bytes()).hexdigest() for v,p in versions.items()},variants={v:dict(trials=sum(r['version']==v for r in rows),all_delivered=all(r['reliability']==1 and r['integrity'] and r['status']=='ok' for r in rows if r['version']==v),requirement_passes=sum(r['requirements_met'] for r in rows if r['version']==v),failures=[r for r in rows if r['version']==v and not r['requirements_met']]) for v in versions},faster=sum(p['improvement_pct']>1 for p in paired),within_1pct=sum(abs(p['improvement_pct'])<=1 for p in paired),slower=sum(p['improvement_pct'] < -1 for p in paired),worst_regressions=sorted(paired,key=lambda p:p['improvement_pct'])[:8],best_improvements=sorted(paired,key=lambda p:p['improvement_pct'],reverse=True)[:8])
 (root/'summary.json').write_text(json.dumps(summary,indent=2))
 print(json.dumps({k:v for k,v in summary.items() if k not in ('variants','hashes','worst_regressions','best_improvements')},indent=2),flush=True)
if __name__=='__main__':main()
