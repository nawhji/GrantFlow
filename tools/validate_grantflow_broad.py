"""Reproducible, bounded GrantFlow workload campaign using the actual ns-3 runner.

Run from GrantFlow with its .venv Python. Each case compares frozen protocol
snapshots. Simulation time, not wall time, determines performance. This script
never edits the protocol under test. Interrupted runs resume from pair.json.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import copy
import csv
import hashlib
import json
import math
import multiprocessing
import os
from pathlib import Path
import random
import shutil
import statistics
import sys
import time
import traceback

REQUIRED_METRICS = frozenset({'reliability.min_ratio', 'step_slowdown.mean_max', 'overhead.max_ratio'})


def requirement_contract(result):
    requirements = result['requirements']
    checked = requirements['checked']
    missing = sorted(REQUIRED_METRICS - checked.keys())
    complete = not missing and not requirements['unchecked']
    return dict(evaluated_requirements=sorted(checked),
                unchecked_requirements=list(requirements['unchecked']),
                missing_required_metrics=missing,
                requirements_complete=complete,
                strict_all_requirements_met=(all(checked[k]['met'] for k in REQUIRED_METRICS) if complete else None),
                raw_all_checked_met=requirements['all_met'])


PEERS = [0, 1, 2, 3, 5, 6, 7, 8]
SHAPES = ['incast', 'alltoall', 'fanout', 'intra_rack', 'cross_rack',
          'ring', 'permutation', 'hotspot', 'uneven']
SIZES = [1, 20, 64, 256, 1400, 1451, 1452, 1453, 2903, 2904, 2905,
         46464, 47916, 64000, 256000, 743424, 744876, 1000000, 3000000]


def event(kind, target='rack*-spine', start=.95, duration=8, **kwargs):
    return dict(kind=kind, target=target, t_s=start, duration_s=duration, **kwargs)


def profiles():
    result = {'clean': []}
    for percent in (.1, 1, 3, 5, 10, 20):
        result[f'loss{percent:g}'] = [event('loss_burst', loss_pct=percent)]
    for direction in ('forward', 'reverse'):
        result[f'loss5_{direction}'] = [event('loss_burst', loss_pct=5, direction=direction)]
    for label, direction in [('data', 'forward'), ('control', 'reverse')]:
        result[f'endpoint_loss5_{label}'] = [event('loss_burst', target='rack1-receiver4', loss_pct=5, direction=direction)]
    result['brief_loss20'] = [event('loss_burst', start=1.1, duration=.15, loss_pct=20)]
    for duration in (.05, .3, 1, 3):
        result[f'blackout{duration:g}'] = [event('blackout', target='rack1-receiver4', start=1.12, duration=duration)]
    result['rack_blackout'] = [event('blackout', target='rack1-spine', start=1.12, duration=.3)]
    result['repeated_blackout'] = [event('blackout', target='rack1-receiver4', start=t, duration=.2) for t in (1.12, 1.7, 4.12)]
    result['loss5_blackout'] = result['loss5'] + result['blackout0.3']
    result['loss10_blackout'] = result['loss10'] + result['blackout1']
    for bandwidth in (25, 50):
        result[f'bw{bandwidth}'] = [event('bw_change', target='rack1-receiver4', bw_mbps=bandwidth)]
    result['rack_bw50'] = [event('bw_change', bw_mbps=50)]
    for delay, jitter in ((.5, 0), (20, 0), (50, 0), (20, 20), (50, 50)):
        result[f'delay{delay:g}_jitter{jitter:g}'] = [event('delay_change', delay_ms=delay, jitter_ms=jitter)]
    result['loss5_jitter'] = result['loss5'] + result['delay20_jitter20']
    result['unreachable'] = [event('blackout', target='rack1-receiver4', start=0, duration=60)]
    return result


def flows_for(shape, size, senders=8, receiver=4, period=3, rounds=2,
              jitter=0, start=1, burst=1):
    peers = [i for i in PEERS if i != receiver]
    if len(peers) < senders:
        peers += [i for i in range(9) if i != receiver and i not in peers]
    sources = [f'sender{i}' for i in peers[:senders]]
    template = dict(pattern='incast', exclude_self=True, direction='allreduce',
                    start_s=start, period_s=period, rounds=rounds,
                    jitter_s=jitter, burst_bytes=size*burst, msg_bytes=size, deadline_s=25)

    def flow(src, dst, amount=None):
        f = dict(template, src=src, dst=dst)
        if amount is not None:
            f.update(msg_bytes=amount, burst_bytes=amount*burst)
        return f

    if shape == 'incast':
        return [flow(sources, f'receiver{receiver}')]
    if shape == 'alltoall':
        return [flow('sender*', 'receiver*')]
    if shape == 'fanout':
        return [flow('sender0', [f'receiver{i}' for i in range(1, 9)])]
    if shape == 'intra_rack':
        return [flow('sender[0-2]', 'receiver[0-2]')]
    if shape == 'cross_rack':
        return [flow('sender[0-2]', 'receiver[6-8]')]
    if shape in ('ring', 'permutation'):
        offset = 1 if shape == 'ring' else 4
        return [flow(f'sender{i}', f'receiver{(i+offset)%9}') for i in range(9)]
    if shape == 'hotspot':
        return [flow(sources, f'receiver{receiver}'),
                dict(pattern='bulk', src='sender0', dst='receiver1',
                     start_s=start+.05, msg_bytes=1400, total_bytes=140000,
                     rate_bps=1_120_000, direction='downlink', deadline_s=25)]
    if shape == 'uneven':
        return [flow(src, f'receiver{receiver}', max(1, size//(1+i%4)))
                for i, src in enumerate(sources)]
    if shape in ('poisson', 'burst'):
        f = dict(src=sources[:3], dst=f'receiver{receiver}', msg_bytes=size,
                 direction='allreduce', start_s=start, duration_s=3, deadline_s=25)
        if shape == 'poisson':
            f.update(pattern='poisson', mean_interval_s=period, count=20)
        else:
            f.update(pattern='burst', gap_min_s=max(.02,period*.5),
                     gap_max_s=max(.04,period*1.5), msgs_per_burst=4,
                     intra_burst_gap_s=jitter)
        return [f]
    raise ValueError(shape)


def generate(repo, target):
    sys.path.insert(0, str(repo))
    from transportlab.trace import build_trace, trace_hash
    faults = profiles()
    cases = []
    seen = set()
    hosts = [f'{role}{i}' for role in ('sender', 'receiver') for i in range(9)]

    def add(family, shape, size, n=8, fault='clean', seed=17, **kwargs):
        card = dict(seed=seed, drain_s=30, flows=flows_for(shape,size,n,**kwargs),
                    events=copy.deepcopy(faults[fault]))
        canonical = json.dumps(card, sort_keys=True, separators=(',', ':'))
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        if digest in seen:
            return False
        trace = build_trace(card, hosts)
        # Bound each trial's offered volume and event count, not its result.
        volume = sum(m.size for m in trace)
        if not trace or volume > 260_000_000 or len(trace) > 5000:
            return False
        seen.add(digest)
        case_id = f'{len(cases)+1:04d}-{family}-{digest[:12]}'
        card['id'] = case_id
        cases.append(dict(case=case_id, family=family, shape=shape, size_bytes=size,
                          senders=len({m.src for m in trace}), requested_senders=n,
                          fault=fault, seed=seed, options=kwargs,
                          offered_bytes=volume, offered_messages=len(trace),
                          fingerprint=trace_hash(trace), card=card,
                          expected_unreachable=fault=='unreachable'))
        return True

    for size in SIZES:
        for n in range(1,9):
            for fault in ('clean','loss1','loss5','loss5_blackout'):
                add('boundary', 'incast', size, n, fault)
    for shape in SHAPES:
        for size in (1400,1453,2905,32000,64000,128000,256000,1000000):
            for fault in ('clean','loss0.1','loss1','loss5','loss10',
                          'loss5_forward','loss5_reverse','blackout0.3',
                          'bw50','delay50_jitter50'):
                add('distribution', shape, size, 8, fault)
    for period in (.02,.1,.5,1.5,3):
        for rounds in (2,4,8):
            for jitter in (0,.02,.2):
                for shape in ('incast','alltoall'):
                    for fault in ('clean','loss5_blackout'):
                        size = 64000 if rounds==8 else 256000
                        add('temporal',shape,size,8,fault,period=period,
                            rounds=rounds,jitter=jitter)
    repeated = [('incast',64000,3,'clean'),('incast',64000,6,'clean'),
                ('incast',256000,8,'clean'),('incast',1000000,8,'loss5'),
                ('alltoall',64000,8,'clean'),('alltoall',64000,8,'loss5'),
                ('alltoall',1000000,8,'loss5_blackout'),
                ('incast',1453,1,'clean'),('incast',1400,6,'loss5'),
                ('hotspot',256000,8,'loss5')]
    for shape,size,n,fault in repeated:
        for seed in range(1,21):
            add('replication',shape,size,n,fault,seed)
    for n in (1,3,6,8):
        add('negative_control','incast',64000,n,'unreachable')
    rng = random.Random(1682026)
    random_faults = [f for f in faults if f!='unreachable']
    while len(cases) < target:
        shape = rng.choice(SHAPES + ['poisson','burst'])
        size = rng.choice(SIZES + [8192,16000,128000,512000,2000000,8000000])
        if rng.random() < .25:
            size = max(1, size + rng.randint(-3,3))
        add('random_interactions',shape,size,rng.randint(1,8),
            rng.choice(random_faults),rng.randint(21,1_000_000),
            receiver=rng.randrange(9),period=rng.choice([.02,.1,.5,1.5,3]),
            rounds=rng.choice([1,2,4,6]),jitter=rng.choice([0,.005,.05,.2]),
            burst=rng.choice([1,1,1,3]))
    if len(cases) > target:
        raise ValueError(f'Target must be at least {len(cases)} to retain systematic cases')
    return cases


def init_worker(repo):
    os.chdir(repo)
    sys.path.insert(0,repo)


def global_round_metric(out, result):
    """Merge round numbers across flows; preserve whole-round completion.

    The harness treats each flow's group separately. Ring and uneven cases
    need the last delivery across all participating flows of the same round.
    Streaming cases have no rounds, so use end-to-end p99 delivery latency.
    Missing messages censor round duration at the simulation end.
    """
    trace = json.loads((out/'trace.json').read_text())
    groups = {}
    for m in trace:
        if m.get('group') is not None:
            groups.setdefault(m['group'].rsplit(':',1)[-1],[]).append(m)
    if not groups:
        return 'latency_p99_ms', result['metrics']['latency_ms']['p99']
    arrivals = {}
    for p in out.glob('endpoint-receiver*.json'):
        ep = json.loads(p.read_text())
        for sample in ep.get('samples',[]):
            arrivals[sample['msg_id']] = sample['t_s']
    values=[]
    for messages in groups.values():
        start=min(m['t_s'] for m in messages)
        end=max(arrivals.get(m['msg_id'],result['duration_s']) for m in messages)
        values.append(1000*(end-start))
    return 'global_round_mean_ms',statistics.mean(values)


def run_case(payload):
    root_string, case = payload
    root = Path(root_string)
    case_dir = root/'trials'/case['case']
    pair_path = case_dir/'pair.json'
    if pair_path.exists():
        cached = json.loads(pair_path.read_text())
        # Rehydrate old cached rows without modifying historical artifacts.
        for row in cached['rows']:
            raw = json.loads((case_dir / row['version'] / 'results.json').read_text())
            row.update(requirement_contract(raw))
        return cached
    from transportlab.orchestrator import run_trial
    rows=[]
    try:
        for version in ('before','after'):
            out=case_dir/version
            saved=out/'results.json'
            if saved.exists():
                result=json.loads(saved.read_text())
            else:
                result=run_trial('datacenter',str(root/'workloads'/(case['case']+'.yaml')),
                                 str(root/'protocols'/(version+'.py')),out,
                                 runner_kind='ns3',seed=case['seed'])
            if result['trace_fingerprint']!=case['fingerprint']:
                raise AssertionError('Application trace differs from the frozen manifest')
            m=result['metrics']
            metric,value=global_round_metric(out,result)
            steps=result['scenario_specific'].get('steps',{})
            drops={k:sum(link[k] for link in result.get('simulator',{}).get('links',{}).values())
                   for k in ('loss_drops','queue_drops','flight_drops','flush_drops')}
            failed=[k for k,v in result['requirements']['checked'].items() if not v['met']]
            rows.append(dict(version=version,status=result['status'],
                             offered=m['reliability']['offered'],delivered=m['reliability']['delivered'],
                             reliability=m['reliability']['ratio'],integrity=result['integrity']['ok'],
                             corrupt=m['reliability']['corrupt'],duplicates=m['reliability']['duplicates'],
                             late=m['reliability']['late'],overhead=m['overhead']['ratio'],
                             metric=metric,completion_ms=value,
                             latency_p99=m['latency_ms']['p99'],latency_max=m['latency_ms']['max'],
                             harness_step_ms=steps.get('step_ms',{}).get('mean'),
                             harness_slowdown=steps.get('slowdown',{}).get('mean'),
                             requirements_met=result['requirements']['all_met'],
                             failed_requirements=failed,drops=drops,
                             crashed_endpoints=result.get('crashed_endpoints',[])))
        for row in rows:
            raw = json.loads((case_dir / row['version'] / 'results.json').read_text())
            row.update(requirement_contract(raw))
        b,a=rows
        complete=all(r['status']=='ok' and r['reliability']==1 and r['integrity'] for r in rows)
        delta=100*(1-a['completion_ms']/b['completion_ms']) if complete and b['completion_ms'] else None
        pair={k:v for k,v in case.items() if k not in ('card',)}
        pair.update(rows=rows,comparison_complete=complete,improvement_pct=delta)
    except Exception:
        pair={k:v for k,v in case.items() if k!='card'}
        pair.update(rows=rows,error=traceback.format_exc(),comparison_complete=False,improvement_pct=None)
    case_dir.mkdir(parents=True,exist_ok=True)
    pair_path.write_text(json.dumps(pair,indent=2))
    return pair


def export(root, cases, pairs, started, final=False):
    pairs=sorted(pairs,key=lambda p:p['case'])
    rows=[]
    comparisons=[]
    for p in pairs:
        meta={k:p[k] for k in ('case','family','shape','size_bytes','senders','fault','seed','expected_unreachable')}
        for r in p['rows']:
            rows.append(dict(meta,**r))
        b,a=(p['rows']+[{},{}])[:2]
        comparisons.append(dict(meta,metric=b.get('metric'),comparison_complete=p['comparison_complete'],
                                before_ms=b.get('completion_ms'),after_ms=a.get('completion_ms'),
                                improvement_pct=p['improvement_pct'],before_pass=b.get('requirements_met'),
                                after_pass=a.get('requirements_met'),before_all_three_met=b.get('strict_all_requirements_met'),after_all_three_met=a.get('strict_all_requirements_met'),error=p.get('error')))
    def save_csv(name, values):
        if not values:return
        fields=list(dict.fromkeys(k for r in values for k in r))
        with (root/name).open('w',newline='') as f:
            w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(values)
    save_csv('metrics.csv',rows)
    save_csv('comparison.csv',comparisons)
    comparable=[p for p in pairs if p['comparison_complete']]
    ordinary=[p for p in pairs if not p['expected_unreachable']]
    summary=dict(planned=len(cases),completed=len(pairs),trials_completed=len(rows),
                 final=final,wall_seconds=round(time.monotonic()-started,1),
                 errors=[dict(case=p['case'],error=p['error']) for p in pairs if p.get('error')],
                 expected_unreachable_cases=sum(p['expected_unreachable'] for p in pairs),
                 paired_complete=len(comparable),faster=sum(p['improvement_pct']>1 for p in comparable),
                 within_1pct=sum(abs(p['improvement_pct'])<=1 for p in comparable),
                 slower=sum(p['improvement_pct'] < -1 for p in comparable),
                 variants={},families={},faults={},worst_regressions=[],best_improvements=[])
    for v in ('before','after'):
        selected=[r for r in rows if r['version']==v and not r['expected_unreachable']]
        summary['variants'][v]=dict(trials=len(selected),
            fully_evaluated_trials=sum(r.get('requirements_complete',False) for r in selected),
            strict_three_metric_passes=sum(r.get('strict_all_requirements_met') is True for r in selected),
            unchecked_trials=sum(not r.get('requirements_complete',False) for r in selected),
            full_delivery=sum(r['status']=='ok' and r['reliability']==1 and r['integrity'] for r in selected),
            requirement_passes=sum(r['requirements_met'] for r in selected),
            crashed_trials=sum(bool(r['crashed_endpoints']) for r in selected),
            corrupt_messages=sum(r['corrupt'] for r in selected),
            delivery_failures=[r['case'] for r in selected if r['reliability']<1 or not r['integrity']],
            failed_requirements={k:sum(k in r['failed_requirements'] for r in selected)
                                 for k in ('reliability.min_ratio','overhead.max_ratio','step_slowdown.mean_max')})
    for key,destination in [('family','families'),('fault','faults')]:
        for value in sorted({p[key] for p in pairs}):
            selected=[p for p in pairs if p[key]==value]
            complete=[p for p in selected if p['comparison_complete']]
            summary[destination][value]=dict(cases=len(selected),complete=len(complete),
                faster=sum(p['improvement_pct']>1 for p in complete),
                slower=sum(p['improvement_pct'] < -1 for p in complete),
                median_improvement_pct=statistics.median(p['improvement_pct'] for p in complete) if complete else None,
                before_pass=sum(r['requirements_met'] for p in selected for r in p['rows'] if r['version']=='before'),
                after_pass=sum(r['requirements_met'] for p in selected for r in p['rows'] if r['version']=='after'),
                before_all_three_met=sum(r.get('strict_all_requirements_met') is True for p in selected for r in p['rows'] if r['version']=='before'),
                after_all_three_met=sum(r.get('strict_all_requirements_met') is True for p in selected for r in p['rows'] if r['version']=='after'),
                fully_evaluated_pairs=sum(all(r.get('requirements_complete', False) for r in p['rows']) for p in selected))
    for key,reverse in [('worst_regressions',False),('best_improvements',True)]:
        ranked=sorted(comparable,key=lambda p:p['improvement_pct'],reverse=reverse)[:20]
        summary[key]=[dict(case=p['case'],shape=p['shape'],size_bytes=p['size_bytes'],fault=p['fault'],
                          improvement_pct=p['improvement_pct'],before_ms=p['rows'][0]['completion_ms'],
                          after_ms=p['rows'][1]['completion_ms']) for p in ranked]
    summary['requirement_count_note'] = 'Legacy requirement_passes and before_pass/after_pass are native all_met over checked metrics. Use strict_three_metric_passes when all three Datacenter targets must be evaluated; missing metrics are N/A, not a pass.'
    (root/'summary.json').write_text(json.dumps(summary,indent=2))
    if final:
        (root/'pairs.json').write_text(json.dumps(pairs,indent=2))
    return summary


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo',type=Path,default=Path.cwd())
    parser.add_argument('--out',type=Path,required=True)
    parser.add_argument('--cases',type=int,default=2048)
    parser.add_argument('--workers',type=int,default=4)
    args=parser.parse_args()
    repo=args.repo.resolve();root=args.out.resolve()
    root.mkdir(parents=True,exist_ok=True)
    snapshots=root/'protocols';snapshots.mkdir(exist_ok=True)
    for version,source in [('before',repo/'runs/grantflow-optimization/protocol-before.py'),('after',repo/'protocol.py')]:
        target=snapshots/(version+'.py')
        if target.exists() and target.read_bytes()!=source.read_bytes():
            raise RuntimeError('Protocol differs from the frozen snapshot; choose a new output directory')
        if not target.exists():shutil.copyfile(source,target)
    cases=generate(repo,args.cases)
    manifest=root/'manifest.json'
    content=json.dumps(cases,indent=2)
    if manifest.exists() and manifest.read_text()!=content:
        raise RuntimeError('Workload manifest changed; choose a new output directory')
    manifest.write_text(content)
    cards=root/'workloads';cards.mkdir(exist_ok=True)
    for case in cases:
        (cards/(case['case']+'.yaml')).write_text(json.dumps(case['card'],indent=2))
    (root/'method.json').write_text(json.dumps(dict(
        protocol_hashes={v:hashlib.sha256((snapshots/(v+'.py')).read_bytes()).hexdigest() for v in ('before','after')},
        runner='ns3',scenario='datacenter',random_generator_seed=1682026,
        message_boundary_sizes=SIZES,shapes=SHAPES+['poisson','burst'],profiles=profiles(),
        input_volume_cap_bytes=260_000_000,input_message_cap=5000,
        time_units='simulator wire milliseconds',
        comparison='Merged global round completion; p99 latency for streaming cases; only fully delivered pairs are ranked.',
        performance_tolerance_pct=1,negative_controls='Four permanently disconnected receiver cases are expected not to deliver.',
        limitations='Locally generated stress workloads; not hidden grading workloads. Artificial bandwidth/delay changes are sensitivity tests. Same trace and seed do not imply identical loss outcomes after packet scheduling changes.'),indent=2))
    print(f'Frozen {len(cases)} case/seed combinations; {2*len(cases)} ns-3 trials; {args.workers} workers.',flush=True)
    started=time.monotonic();pairs=[]
    with concurrent.futures.ProcessPoolExecutor(max_workers=args.workers,
            mp_context=multiprocessing.get_context('spawn'),initializer=init_worker,initargs=(str(repo),)) as pool:
        pending={pool.submit(run_case,(str(root),case)):case['case'] for case in cases}
        for future in concurrent.futures.as_completed(pending):
            pair=future.result();pairs.append(pair)
            if len(pairs)%20==0 or len(pairs)==len(cases):
                s=export(root,cases,pairs,started)
                print(json.dumps(dict(done=s['completed'],planned=s['planned'],trials=s['trials_completed'],
                    faster=s['faster'],slower=s['slower'],errors=len(s['errors']),
                    before_full=s['variants']['before']['full_delivery'],after_full=s['variants']['after']['full_delivery'],
                    seconds=s['wall_seconds'])),flush=True)
    s=export(root,cases,pairs,started,final=True)
    print('FINISHED '+json.dumps({k:s[k] for k in ('completed','trials_completed','paired_complete','faster','within_1pct','slower','wall_seconds')}),flush=True)

if __name__=='__main__':
    main()
