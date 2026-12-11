"""Audit a completed broad validation campaign and produce comparison figures."""
import argparse
import collections
import hashlib
import json
import math
from pathlib import Path
import random
import statistics


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('root',type=Path)
    args=p.parse_args();root=args.root.resolve()
    summary=json.loads((root/'summary.json').read_text())
    manifest=json.loads((root/'manifest.json').read_text())
    pairs=json.loads((root/'pairs.json').read_text())
    method=json.loads((root/'method.json').read_text())
    assert summary['final'] and len(manifest)==len(pairs)==summary['planned']
    assert not summary['errors'], summary['errors']
    assert len({p['case'] for p in pairs})==len(pairs)
    for version in ('before','after'):
        digest=hashlib.sha256((root/'protocols'/f'{version}.py').read_bytes()).hexdigest()
        assert digest==method['protocol_hashes'][version]
    by_id={c['case']:c for c in manifest}
    grouped=collections.defaultdict(list)
    for pair in pairs:
        case=by_id[pair['case']]
        assert len(pair['rows'])==2
        assert pair['fingerprint']==case['fingerprint']
        assert {r['version'] for r in pair['rows']}=={'before','after'}
        card=dict(case['card']);card.pop('id');card.pop('seed')
        grouped[json.dumps(card,sort_keys=True)].append(pair)
    rng=random.Random(20261124)
    replicates=[]
    for configuration,selected in grouped.items():
        if len(selected)<15:continue
        complete=[r for r in selected if r['comparison_complete']]
        values=[r['improvement_pct'] for r in complete]
        if not values:continue
        n=len(values)
        bootstrap=sorted(statistics.mean(rng.choices(values,k=n)) for _ in range(2000))
        c=selected[0]
        replicates.append(dict(shape=c['shape'],size_bytes=c['size_bytes'],senders=c['senders'],
            fault=c['fault'],seeds=len({r['seed'] for r in selected}),complete=n,
            mean_improvement_pct=statistics.mean(values),median_improvement_pct=statistics.median(values),
            minimum_improvement_pct=min(values),maximum_improvement_pct=max(values),
            mean_improvement_95pct_bootstrap_ci=[bootstrap[49],bootstrap[1949]],
            faster=sum(v>1 for v in values),slower=sum(v < -1 for v in values),
            before_pass=sum(r['rows'][0]['requirements_met'] for r in selected),
            after_pass=sum(r['rows'][1]['requirements_met'] for r in selected)))
    replicates.sort(key=lambda r:(r['shape'],r['size_bytes'],r['senders'],r['fault']))
    ordinary=[r for r in pairs if not r['expected_unreachable']]
    audit=dict(case_seed_combinations=len(pairs),unique_workloads_excluding_seed=len(grouped),
        trials=sum(len(p['rows']) for p in pairs),
        independently_recomputed_pair_count=len(list((root/'trials').glob('*/pair.json'))),
        protocol_hashes=method['protocol_hashes'],replication_groups=replicates,
        expected_unreachable=[dict(case=r['case'],before=r['rows'][0]['reliability'],after=r['rows'][1]['reliability']) for r in pairs if r['expected_unreachable']],
        families=dict(collections.Counter(r['family'] for r in pairs)),
        shapes=dict(collections.Counter(r['shape'] for r in pairs)),
        profile_count=len({r['fault'] for r in pairs}),
        actual_message_size_range=[min(f['msg_bytes'] for c in manifest for f in c['card']['flows']),max(f['msg_bytes'] for c in manifest for f in c['card']['flows'])],
        total_messages_offered_per_version=sum(r['offered_messages'] for r in ordinary),
        total_bytes_offered_per_version=sum(r['offered_bytes'] for r in ordinary),
        ordinary_non_complete_pairs=[r['case'] for r in ordinary if not r['comparison_complete']],
        streaming_pairs=sum(r['shape'] in ('poisson','burst') for r in pairs),
        timing_note='Round cases merge all flow groups of the same round; streaming uses p99 latency. Performance counts only rank pairs with full delivery in both versions. Harness requirement scores retain the original per-flow definition.',
        statistical_note='Conditions were deliberately selected for coverage and are not a probability distribution of hidden workloads. Bootstrap intervals apply only to repeated seeds of the same frozen workload.')
    (root/'audit.json').write_text(json.dumps(audit,indent=2))
    print(json.dumps({k:v for k,v in audit.items() if k not in ('protocol_hashes','replication_groups','expected_unreachable','ordinary_non_complete_pairs')},indent=2))
    for r in replicates:print(json.dumps(r))

    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import numpy as np
    plt.rcParams.update({'font.size':11,'axes.spines.top':False,'axes.spines.right':False})
    complete=[p for p in pairs if p['comparison_complete']]
    gains=np.array([p['rows'][0]['completion_ms']/p['rows'][1]['completion_ms'] for p in complete])
    fig,axes=plt.subplots(1,2,figsize=(13,5.4),layout='constrained')
    axes[0].plot(np.sort(gains),np.arange(1,len(gains)+1)/len(gains),color='#2868b2',lw=2)
    axes[0].axvline(1,color='#555555',ls='--',lw=1)
    axes[0].set(xscale='log',xlabel='Before time / after time (log scale)',ylabel='Fraction of comparable cases',
                title='Completion time across all comparable cases',ylim=(0,1))
    limits=axes[0].get_xlim()
    ticks=[v for v in (.02,.05,.1,.2,.5,1,2,5,10) if limits[0]<=v<=limits[1]]
    axes[0].set_xticks(ticks,[f'{v:g}' for v in ticks])
    axes[0].xaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
    axes[0].set_xlim(limits)
    axes[0].grid(alpha=.18)
    axes[0].text(.03,.95,f'Faster: {summary["faster"]}\nWithin 1%: {summary["within_1pct"]}\nSlower: {summary["slower"]}',transform=axes[0].transAxes,va='top')
    family_labels={'boundary':'Fragment and load boundaries','distribution':'Destination distributions','temporal':'Overlapping rounds / staggered arrivals','replication':'Repeated random seeds','random_interactions':'Random parameter combinations','targeted_followup':'Targeted regression repetitions'}
    names=[name for name in family_labels if any(p['family']==name for p in complete)]
    labels=[family_labels[name] for name in names]
    faster=[];similar=[];slower=[]
    for name in names:
        subset=[p for p in complete if p['family']==name]
        faster.append(sum(p['improvement_pct']>1 for p in subset))
        similar.append(sum(abs(p['improvement_pct'])<=1 for p in subset))
        slower.append(sum(p['improvement_pct'] < -1 for p in subset))
    y=np.arange(len(names))
    axes[1].barh(y,faster,color='#2a915c',label='Faster >1%')
    axes[1].barh(y,similar,left=faster,color='#b9bfc7',label='Within 1%')
    axes[1].barh(y,slower,left=np.array(faster)+similar,color='#bf4f49',label='Slower >1%')
    axes[1].set(yticks=y,yticklabels=labels,xlabel='Case / seed combinations',title='Where the candidate improves or regresses')
    axes[1].invert_yaxis();axes[1].legend(loc='lower right',frameon=False)
    fig.suptitle(f'GrantFlow: {summary["trials_completed"]:,} ns-3 trials across {summary["completed"]:,} case / seed combinations',fontsize=15)
    fig.supxlabel('Frozen protocols; identical application traces. Unreachable controls are excluded from performance ranking.',fontsize=10)
    fig.savefig(root/'overview.png',dpi=170);fig.savefig(root/'overview.svg');plt.close(fig)

    if replicates:
        fig,ax=plt.subplots(figsize=(11,7),layout='constrained')
        for i,r in enumerate(replicates):
            mean=r['mean_improvement_pct'];lo,hi=r['mean_improvement_95pct_bootstrap_ci']
            ax.errorbar(mean,i,xerr=[[max(0,mean-lo)],[max(0,hi-mean)]],fmt='o',capsize=4,
                        color='#2a915c' if mean>=0 else '#bf4f49')
        labels=[f'{r["shape"]}, {r["size_bytes"]:,} B, {r["senders"]} senders, {r["fault"]}' for r in replicates]
        ax.set(yticks=range(len(replicates)),yticklabels=labels,xlabel='Reduction in completion time (%)',
               title='Repeated seeds: mean change and 95% bootstrap interval')
        ax.axvline(0,color='#666666',ls='--',lw=1);ax.grid(axis='x',alpha=.2);ax.invert_yaxis()
        fig.supxlabel('Paired seeds are resampled within each workload; sample counts are in audit.json. Positive is faster; negative is slower.',fontsize=10)
        fig.savefig(root/'replication.png',dpi=170);fig.savefig(root/'replication.svg');plt.close(fig)

if __name__=='__main__':main()
