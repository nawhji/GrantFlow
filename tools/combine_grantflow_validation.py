"""Combine audited campaigns, preserving their distinct sampling purposes."""
import csv
import hashlib
import json
from pathlib import Path
import random
import statistics
import sys

repo=Path(sys.argv[1]).resolve()
root=repo/'runs/grantflow-validation-broad'
follow=repo/'runs/grantflow-validation-followup'
all_pairs=[];identities=set();workloads=set();grouped={};sources={}
for folder in (root,follow):
    summary=json.loads((folder/'summary.json').read_text())
    audit=json.loads((folder/'audit.json').read_text())
    assert summary['final'] and not summary['errors']
    pairs=json.loads((folder/'pairs.json').read_text())
    manifest={c['case']:c for c in json.loads((folder/'manifest.json').read_text())}
    assert len(list((folder/'trials').glob('*/pair.json')))==len(pairs)
    for pair in pairs:
        card=dict(manifest[pair['case']]['card']);card.pop('id')
        canonical=json.dumps(card,sort_keys=True)
        assert canonical not in identities, 'Duplicate case and seed across campaigns'
        identities.add(canonical)
        card.pop('seed');configuration=json.dumps(card,sort_keys=True)
        workloads.add(configuration);grouped.setdefault(configuration,[]).append(pair)
        pair['cohort']=folder.name
        all_pairs.append(pair)
    sources[folder.name]=dict(trials=summary['trials_completed'],cases=summary['completed'],
        faster=summary['faster'],within_1pct=summary['within_1pct'],slower=summary['slower'])
    assert audit['protocol_hashes']==json.loads((root/'method.json').read_text())['protocol_hashes']
rows=[]
for p in all_pairs:
    b,a=p['rows']
    rows.append(dict(cohort=p['cohort'],case=p['case'],family=p['family'],shape=p['shape'],
        size_bytes=p['size_bytes'],senders=p['senders'],fault=p['fault'],seed=p['seed'],
        expected_unreachable=p['expected_unreachable'],metric=b['metric'],
        before_ms=b['completion_ms'],after_ms=a['completion_ms'],
        comparison_complete=p['comparison_complete'],improvement_pct=p['improvement_pct'],
        before_reliability=b['reliability'],after_reliability=a['reliability'],
        before_pass=b['requirements_met'],after_pass=a['requirements_met'],
        before_overhead=b['overhead'],after_overhead=a['overhead'],
        before_queue_drops=b['drops']['queue_drops'],after_queue_drops=a['drops']['queue_drops']))
with (root/'campaign_comparison.csv').open('w',newline='') as f:
    w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
complete=[p for p in all_pairs if p['comparison_complete']]
ordinary=[p for p in all_pairs if not p['expected_unreachable']]
fuzz=json.loads((root/'packet-faults/summary.json').read_text())
rng=random.Random(20261124);replicates=[]
for configuration,selected in grouped.items():
    if len(selected)<15:continue
    values=[p['improvement_pct'] for p in selected if p['comparison_complete']]
    if not values:continue
    bootstrap=sorted(statistics.mean(rng.choices(values,k=len(values))) for _ in range(2000))
    p=selected[0]
    replicates.append(dict(shape=p['shape'],size_bytes=p['size_bytes'],senders=p['senders'],fault=p['fault'],
        seeds=len({p['seed'] for p in selected}),mean_improvement_pct=statistics.mean(values),
        mean_improvement_95pct_bootstrap_ci=[bootstrap[49],bootstrap[1949]],
        before_mean_ms=statistics.mean(p['rows'][0]['completion_ms'] for p in selected),
        after_mean_ms=statistics.mean(p['rows'][1]['completion_ms'] for p in selected),
        faster=sum(v>1 for v in values),within_1pct=sum(abs(v)<=1 for v in values),slower=sum(v < -1 for v in values)))
summary=dict(unique_workload_configurations=len(workloads),case_seed_combinations=len(all_pairs),
    ns3_trials=sum(len(p['rows']) for p in all_pairs),ordinary_cases=len(ordinary),
    expected_unreachable_cases=sum(p['expected_unreachable'] for p in all_pairs),
    complete_pairs=len(complete),faster=sum(p['improvement_pct']>1 for p in complete),
    within_1pct=sum(abs(p['improvement_pct'])<=1 for p in complete),slower=sum(p['improvement_pct'] < -1 for p in complete),
    variants={v:dict(trials=len(ordinary),full_delivery=sum(r['reliability']==1 and r['integrity'] and r['status']=='ok' for p in ordinary for r in p['rows'] if r['version']==v),
        requirement_passes=sum(r['requirements_met'] for p in ordinary for r in p['rows'] if r['version']==v),
        crashes=sum(bool(r['crashed_endpoints']) for p in ordinary for r in p['rows'] if r['version']==v),
        corrupt_messages=sum(r['corrupt'] for p in ordinary for r in p['rows'] if r['version']==v)) for v in ('before','after')},
    cohorts=sources,packet_fault_injection=fuzz,replication_groups=replicates,
    protocol_unchanged=hashlib.sha256((repo/'protocol.py').read_bytes()).hexdigest()==json.loads((root/'method.json').read_text())['protocol_hashes']['after'],
    interpretation='These are deliberate stress tests, not a random sample of hidden workloads. Follow-up sampling targets observed regressions. Artificially disconnected controls are excluded from ordinary reliability totals. Incomplete pairs are excluded from speed ranking. The ns-3 horizon is the last offer plus 30 seconds; incomplete does not mean impossible forever.')
assert summary['protocol_unchanged']
(root/'campaign_summary.json').write_text(json.dumps(summary,indent=2))
for k,v in summary.items():
    if k not in ('replication_groups','interpretation'):print(k,json.dumps(v))
for p in replicates:
    if p['shape']=='permutation' or (p['shape']=='incast' and p['size_bytes']==64000):print('REPLICATION',json.dumps(p))

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
plt.rcParams.update({'font.size':11,'axes.spines.top':False,'axes.spines.right':False})
fig,axes=plt.subplots(1,2,figsize=(13.5,6),layout='constrained')
ratios=sorted(p['rows'][0]['completion_ms']/p['rows'][1]['completion_ms'] for p in complete)
axes[0].plot(ratios,np.arange(1,len(ratios)+1)/len(ratios),lw=2,color='#2868b2')
axes[0].axvline(1,color='#777777',ls='--',lw=1)
axes[0].set(xscale='log',xlabel='Before time / after time (log scale)',ylabel='Fraction of comparable pairs',ylim=(0,1),title='Completion time across comparable pairs')
limits=axes[0].get_xlim()
ticks=[v for v in (.02,.05,.1,.2,.5,1,2,5,10) if limits[0]<=v<=limits[1]]
axes[0].set_xticks(ticks,[f'{v:g}' for v in ticks]);axes[0].set_xlim(limits)
axes[0].xaxis.set_minor_formatter(matplotlib.ticker.NullFormatter());axes[0].grid(alpha=.18)
axes[0].text(.04,.95,f'Faster: {summary["faster"]:,}\nWithin 1%: {summary["within_1pct"]:,}\nSlower: {summary["slower"]:,}',transform=axes[0].transAxes,va='top')
labels={'boundary':'Fragment and load boundaries','distribution':'Destination distributions','temporal':'Round overlap / arrival timing','replication':'Repeated seeds (initial sweep)','random_interactions':'Random parameter combinations','targeted_followup':'Targeted regression repetitions'}
names=list(labels);win=[];tie=[];lose=[]
for name in names:
    selected=[p for p in complete if p['family']==name]
    win.append(sum(p['improvement_pct']>1 for p in selected))
    tie.append(sum(abs(p['improvement_pct'])<=1 for p in selected))
    lose.append(sum(p['improvement_pct'] < -1 for p in selected))
y=np.arange(len(names))
axes[1].barh(y,win,color='#2a915c',label='Faster >1%')
axes[1].barh(y,tie,left=win,color='#b9bfc7',label='Within 1%')
axes[1].barh(y,lose,left=np.array(win)+tie,color='#bf4f49',label='Slower >1%')
axes[1].set(yticks=y,yticklabels=[labels[n] for n in names],xlabel='Case / seed combinations',title='Results by experiment cohort')
axes[1].invert_yaxis();axes[1].legend(frameon=False,loc='lower right')
fig.suptitle(f'GrantFlow: {summary["ns3_trials"]:,} ns-3 trials, {summary["case_seed_combinations"]:,} workload / seed pairs',fontsize=15)
fig.supxlabel('Deliberately selected stress tests. Incomplete and unreachable pairs are excluded from speed rankings.',fontsize=10)
fig.savefig(root/'campaign_overview.png',dpi=170);fig.savefig(root/'campaign_overview.svg');plt.close(fig)

replicates.sort(key=lambda p:(p['shape'],p['size_bytes'],p['senders'],p['fault']))
fig,ax=plt.subplots(figsize=(12,10),layout='constrained')
for i,r in enumerate(replicates):
    mean=r['mean_improvement_pct'];lo,hi=r['mean_improvement_95pct_bootstrap_ci']
    ax.errorbar(mean,i,xerr=[[max(0,mean-lo)],[max(0,hi-mean)]],fmt='o',capsize=3,color='#2a915c' if mean>=0 else '#bf4f49')
labels=[f'{r["shape"]}, {r["size_bytes"]:,} B, {r["senders"]} senders, {r["fault"]}' for r in replicates]
ax.set(yticks=range(len(replicates)),yticklabels=labels,xlabel='Reduction in completion time (%)',title='Twenty-seed repetitions: mean change and 95% bootstrap interval')
ax.axvline(0,color='#666666',ls='--',lw=1);ax.grid(axis='x',alpha=.2);ax.invert_yaxis()
fig.supxlabel('Positive is faster; negative is slower. Repetitions confirm specific workloads, not all hidden workload distributions.',fontsize=10)
fig.savefig(root/'campaign_replication.png',dpi=170);fig.savefig(root/'campaign_replication.svg');plt.close(fig)
