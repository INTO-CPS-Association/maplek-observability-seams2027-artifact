#!/usr/bin/env python3
"""Recompute paper numbers and figure tables from the included evaluation rows."""
import argparse
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
import statistics

ROOT = Path(__file__).resolve().parent


def require(condition, message):
    if not condition:
        raise ValueError(message)


DATA_ROOT = ROOT / 'paper-data'


def read_csv(name):
    path = ROOT / name if (ROOT / name).exists() else DATA_ROOT / name
    with path.open(newline='', encoding='utf-8') as stream:
        return list(csv.DictReader(stream))


def write_csv(directory, name, rows):
    with (directory / name).open('w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def load_json(name):
    path = ROOT / name if (ROOT / name).exists() else DATA_ROOT / name
    return json.loads(path.read_text())


def rq1():
    rows = read_csv('data/rq1-cases.csv')
    controls = read_csv('data/rq1-controls.csv')
    catalogue = read_csv('shard/catalogue.csv')
    require(len({r['case_id'] for r in rows + controls}) == len(rows) + len(controls), 'Duplicate RQ1 case ID')
    primary = [r for r in rows if r['role'] == 'primary']
    variants = [r for r in rows if r['role'] == 'variant']
    require(len({r['fault_class'] for r in primary}) == len(primary) == len(catalogue), 'Primary catalogue mismatch')
    primary_by_id = {r['case_id']: r for r in primary}
    for c in catalogue:
        require(c['primary_case'] in primary_by_id, f'Missing primary: {c["id"]}')
        p = primary_by_id[c['primary_case']]
        require(p['fault_class'] == c['id'], 'Primary class mismatch')
        expected_variants = set(filter(None, c['variants'].split(';')))
        actual_variants = {r['case_id'] for r in variants if r['fault_class'] == c['id']}
        require(expected_variants == actual_variants, f'Variant catalogue mismatch: {c["id"]}')
    totals = Counter(r['outcome_strengthened'] for r in primary)
    vtot = Counter(r['outcome_strengthened'] for r in variants)
    strata = Counter((r['stratum'], r['outcome_strengthened']) for r in primary)
    numbers = dict(CampaignClasses=len(primary), CampaignDetected=totals['detected'],
                   CampaignUndetected=totals['missed'] + totals['not-expressible'], CampaignFaultCases=len(rows),
                   CampaignControls=len(controls), CampaignScenarioCases=sum(r['mechanism'] == 'scenario' for r in rows),
                   CampaignIntegrityClasses=sum(r['integrity_also_raised'] == '1' for r in primary if r['outcome_strengthened'] == 'detected'),
                   CampaignVariants=len(variants), CampaignVariantsDetected=vtot['detected'],
                   CampaignVariantsUndetected=vtot['missed'], CampaignVariantsInvalid=vtot['invalid'],
                   CampaignEdits=sum(r['mechanism'] == 'journal-edit' for r in rows))
    for prefix, stratum in [('Condition', 'managed-condition'), ('Loop', 'managing-loop-fault'), ('Closed', 'closed-loop-failure')]:
        numbers['Campaign' + prefix + 'Detected'] = strata[stratum, 'detected']
        numbers['Campaign' + prefix + 'Total'] = sum(r['stratum'] == stratum for r in primary)
    families = []
    for family in ['MC'] + [f'MF-{i:02d}' for i in range(1, 16)] + ['CF']:
        group = [r for r in primary if r['family'] == family]
        families.append(dict(family=family, detected=sum(r['outcome_strengthened'] == 'detected' for r in group),
                             undetected=sum(r['outcome_strengthened'] in ('missed', 'not-expressible') for r in group)))
    return numbers, families


def rq2():
    rows = read_csv('data/rq2-trials.csv')
    require(len({r['trial'] for r in rows}) == len(rows), 'Duplicate RQ2 trial')
    rates = sorted({int(r['records_per_second']) for r in rows})
    cases = sorted({r['case'] for r in rows})
    measured = [r for r in rows if r['role'] == 'measurement']
    require(all(r['trace_complete'] == r['complete_outputs'] == 'True' and r['expected_records'] == r['received_records'] for r in rows), 'Incomplete RQ2 output')
    for rate in rates:
        for case in cases:
            cell = [r for r in rows if int(r['records_per_second']) == rate and r['case'] == case]
            require(Counter(r['role'] for r in cell) == {'measurement': 30, 'warmup': 1, 'control': 1}, 'Incomplete RQ2 cell')
            require({int(r['replicate']) for r in cell if r['role'] == 'measurement'} == set(range(1, 31)), 'Incomplete RQ2 repetitions')
    for row in measured:
        require(row['measurement_status'] == 'valid' and row['finding_status'] == 'found', 'Invalid measurement')
        require(row['finding_seq'] == row['target_seq'], 'Wrong decisive record')
        actual = (int(row['receipt_ns']) - int(row['admission_ns'])) / 1e6
        require(math.isclose(actual, float(row['latency_ms']), abs_tol=1e-9), 'Latency differs from timestamps')
    require(all(r['finding_status'] == 'quiet' for r in rows if r['role'] in ('control', 'warmup')), 'Nonquiet RQ2 control/warmup')
    table = []
    for rate in rates:
        values = sorted(float(r['latency_ms']) for r in measured if int(r['records_per_second']) == rate)
        table.append(dict(records_per_second=rate, measurements=len(values), median_ms=statistics.median(values),
                          p95_ms=values[math.ceil(.95 * len(values)) - 1], maximum_ms=max(values)))
    through = lambda key: max(r['records_per_second'] for r in table
                              if all(q[key] < 10 for q in table if q['records_per_second'] <= r['records_per_second']))
    crossed = next(r for r in table if r['maximum_ms'] > 500)
    numbers = dict(LatencyMeasured=len(measured), LatencyRates=len(rates), LatencyMinRate=min(rates),
                   LatencyMaxRate=max(rates), LatencyWarmups=sum(r['role'] == 'warmup' for r in rows),
                   LatencyControls=sum(r['role'] == 'control' for r in rows), LatencyPerRate=table[0]['measurements'],
                   LatencyTarget=10, LatencyMedianTargetRate=through('median_ms'), LatencyQuantileTargetRate=through('p95_ms'),
                   LatencyModestMaxQuantile=f'{max(r["p95_ms"] for r in table if r["records_per_second"] <= 768):.1f}',
                   LatencyModestMaxRate=768, LatencyBudgetCrossRate=crossed['records_per_second'],
                   LatencyBudgetCrossMaximum=f'{crossed["maximum_ms"]:.1f}',
                   LatencyMaxRateMedian=f'{table[-1]["median_ms"]:.1f}',
                   LatencyMaxRateQuantile=f'{table[-1]["p95_ms"]:.1f}',
                   LatencyMaxRateMaximum=f'{table[-1]["maximum_ms"]:.1f}')
    return numbers, table


def rq3():
    rows = read_csv('data/rq3-cases.csv')
    expected = load_json('results/rq3-expected.json')
    views = expected['views']
    properties = list(expected['property_names'])
    require(len({r['name'] for r in rows}) == len(rows), 'Duplicate RQ3 case')
    faults = [r for r in rows if r['truth'] == 'fault']
    controls = [r for r in rows if r['truth'] == 'valid-control']
    rejected = [r for r in rows if r['truth'] == 'source-rejection']
    require(len(faults) + len(controls) + len(rejected) == len(rows), 'Unknown RQ3 truth')
    require(all(r['disposition'] == 'detected' and r['F'] for r in faults), 'Full-view fault not detected')
    require(all(r['disposition'] == 'quiet-control' and all(not r[v] for v in views) for r in controls), 'Control has findings')
    require(all(r['disposition'] == 'source-rejection' and all(not r[v] for v in views) for r in rejected), 'Source rejection credited')
    require(all(set(filter(None, r[v].split(';'))) <= set(properties) for r in rows for v in views), 'Unknown property')
    survival = {v: sum(bool(r[v]) for r in faults) for v in views}
    props = {}
    for p in properties:
        full = [r for r in faults if p in r['F'].split(';')]
        props[p] = dict(n=len(full), still={v: sum(p in r[v].split(';') for r in full) for v in views})
    origins = {}
    for origin in sorted({r['origin'] for r in rows}):
        subset = [r for r in faults if r['origin'] == origin]
        origins[origin] = dict(faults=len(subset), controls=sum(r['origin'] == origin for r in controls),
                               source_rejections=sum(r['origin'] == origin for r in rejected),
                               still={v: sum(bool(r[v]) for r in subset) for v in views})
    computed = dict(cases=len(rows), source_valid=len(faults) + len(controls), violating=len(faults),
                    quiet=len(controls), source_rejections=len(rejected),
                    paired_replays=(len(faults) + len(controls)) * len(views),
                    survival=survival, properties=props, origins=origins)
    for key, value in computed.items():
        require(value == expected[key], f'RQ3 expected aggregate mismatch: {key}')
    numbers = dict(AblationCases=len(rows), AblationSourceValid=computed['source_valid'], AblationViolating=len(faults),
                   AblationQuiet=len(controls), AblationRejected=len(rejected), AblationPaired=computed['paired_replays'],
                   AblationViews=len(views), AblationProperties=len(properties), AblationEventsOnlyCount=survival['-W-I-C-steps'])
    for suffix, view in [('NoReads', '-R'), ('NoSteps', '-steps'), ('NoIdentity', '-I'), ('NoCausality', '-C')]:
        numbers['Ablation' + suffix] = f'{100 * survival[view] / len(faults):.1f}'
    for suffix, origin, view in [('SystemNoReads', 'application-execution', '-R'),
                                 ('SystemNoSteps', 'application-execution', '-steps'),
                                 ('SystemNoIdentity', 'application-execution', '-I'),
                                 ('EditsNoIdentity', 'capture-defect', '-I')]:
        o = origins[origin]
        numbers['Ablation' + suffix] = f'{100 * o["still"][view] / o["faults"]:.1f}'
    # Match the paper's ordering and rounding, keeping exact numerators too.
    ordered = sorted(views, key=lambda v: -survival[v])
    survival_table = [dict(view=v.replace('-steps', '-S'), detected=survival[v], faults=len(faults),
                           percent=round(100 * survival[v] / len(faults), 1)) for v in ordered]
    capability = []
    for p, counts in props.items():
        for view in ordered:
            if view != 'F':
                capability.append(dict(property=p.replace('P', 'C'), name=expected['property_names'][p],
                                       view=view.replace('-steps', '-S'), full_view=counts['n'],
                                       retained=counts['still'][view],
                                       percent=round(100 * counts['still'][view] / counts['n'])))
    origin_table = [dict(origin=o, faults=r['faults'], controls=r['controls'], source_rejections=r['source_rejections'],
                         **{v.replace('-steps', '-S'): round(100 * r['still'][v] / r['faults'], 1)
                            for v in ('-I', '-R', '-steps')}) for o, r in origins.items()]
    return numbers, survival_table, capability, origin_table


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, help='Write figure data to a directory outside the package')
    args = parser.parse_args()
    if args.output:
        require(not args.output.resolve().is_relative_to(ROOT.resolve()), 'Choose an output directory outside the package')
    a, families = rq1()
    b, latency = rq2()
    c, survival, capability, origins = rq3()
    numbers = {**a, **b, **c}
    expected = load_json('results/paper-values.json')
    # Capture count and baseline size describe source generation, not case-result aggregation.
    protocol = {r['parameter']: r['value'] for r in read_csv('methods/parameters.csv') if r['study'] == 'RQ1'}
    metadata = {'CampaignCaptures': int(protocol['captures']), 'CampaignRecords': int(protocol['baseline records'])}
    for key, value in metadata.items():
        numbers[key] = value
    require(set(numbers) == set(expected), f'Paper metric set differs: {set(numbers) ^ set(expected)}')
    for key, value in numbers.items():
        require(str(value) == expected[key].replace(',', ''), f'{key}: {value} != {expected[key]}')
    print(f'RQ1: {a["CampaignDetected"]}/{a["CampaignClasses"]} primary cases; variants {a["CampaignVariantsDetected"]} detected, {a["CampaignVariantsUndetected"]} undetected, {a["CampaignVariantsInvalid"]} invalid; {a["CampaignControls"]} controls.')
    print(f'RQ2: {b["LatencyMeasured"]} measurements at {b["LatencyRates"]} rates; {b["LatencyWarmups"]} warm-ups and {b["LatencyControls"]} controls. At {b["LatencyMaxRate"]} records/s: median {b["LatencyMaxRateMedian"]} ms, p95 {b["LatencyMaxRateQuantile"]} ms.')
    print(f'RQ3: {c["AblationViolating"]} faults, {c["AblationQuiet"]} controls, {c["AblationRejected"]} source rejections; all eleven views and C1-C9 aggregates agree.')
    print(f'All {len(numbers) - len(metadata)} recomputed paper metrics agree; two source-generation metadata values match the recorded protocol.')
    if args.output:
        args.output.mkdir(parents=True, exist_ok=True)
        for name, rows in [('rq1-families.csv', families), ('rq2-latency.csv', latency),
                           ('rq3-survival.csv', survival), ('rq3-capability.csv', capability), ('rq3-origins.csv', origins)]:
            write_csv(args.output, name, rows)
        (args.output / 'paper-values.json').write_text(json.dumps(numbers, indent=2) + '\n')


if __name__ == '__main__':
    main()
