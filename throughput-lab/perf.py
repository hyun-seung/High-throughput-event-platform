#!/usr/bin/env python3
"""Short fixed-partition comparisons. Stop escalation when backlog persists."""
import csv
import json
import os
import subprocess
import threading
import time
os.environ['LAB_EVIDENCE_KIND'] = 'perf'
import verify as h

STOP = threading.Event()

def values(text):
    result = {}
    for line in text.splitlines():
        if line and not line.startswith('#'):
            parts = line.rsplit(" ", 1)
            if len(parts) >= 2:
                try:
                    result[parts[0]] = float(parts[1])
                except ValueError:
                    pass
    return result

def sample_resources(directory):
    with open(directory / 'resources.jsonl', 'w') as out:
        while not STOP.is_set():
            snapshot = {'time': time.time()}
            try:
                snapshot['docker'] = subprocess.check_output(['docker', 'stats', '--no-stream', '--format', '{{json .}}',
                    'event-throughput-lab-kafka-1', 'event-throughput-lab-postgres-1', 'event-throughput-lab-redis-1'], text=True, timeout=15)
                pids = ','.join(str(p.pid) for p in h.PROCESSES.values())
                snapshot['jvm'] = subprocess.check_output(['ps', '-p', pids, '-o', 'pid,pcpu,rss'], text=True, timeout=5)
            except Exception as error:
                snapshot['error'] = str(error)
            out.write(json.dumps(snapshot) + '\n')
            out.flush()
            STOP.wait(1)

def stage(name, rate, seconds):
    directory = h.EVIDENCE / name
    directory.mkdir()
    STOP.clear()
    sampler = threading.Thread(target=sample_resources, args=(directory,))
    sampler.start()
    try:
        h.driver('load', rate, seconds, directory)
    finally:
        STOP.set()
        sampler.join()
    before = {role: (directory / (role + '-before.prom')).read_text() for role in ['api','prepare','sink']}
    after = {role: (directory / (role + '-after.prom')).read_text() for role in ['api','prepare','sink']}
    # Driver snapshots WAL and metrics after its own warmup and after drain.
    summary = {}
    for line in (directory / 'summary.properties').read_text().splitlines():
        if line and not line.startswith('#'):
            key, value = line.split('=', 1)
            summary[key] = value
    for role in ['prepare','sink']:
        b, a = values(before[role]), values(after[role])
        def diff(metric):
            key = f'{metric}{{stage="{role}"}}'
            return a.get(key, 0) - b.get(key, 0)
        batches = diff('lab_processing_batch_seconds_count')
        records = diff('lab_batch_records_sum')
        elapsed = diff('lab_processing_batch_seconds_sum') * 1000
        summary[role + '_batches'] = batches
        summary[role + '_records'] = records
        elapsed_snapshot = values(after[role]).get('process_uptime_seconds', 0) - values(before[role]).get('process_uptime_seconds', 0)
        summary[role + '_snapshot_seconds'] = elapsed_snapshot
        summary[role + '_observed_records_per_second'] = records / elapsed_snapshot if elapsed_snapshot > 0 else None
        summary[role + '_batch_ms'] = elapsed / batches if batches else None
        summary[role + '_batch_records'] = records / batches if batches else None
        summary[role + '_record_ms'] = elapsed / records if records else None
    for role in ['api','prepare','sink']:
        b, a = values(before[role]), values(after[role])
        summary[role + '_cpu_seconds'] = (a.get('process_cpu_time_ns_total', 0) - b.get('process_cpu_time_ns_total', 0)) / 1e9
        for metric in ['hikaricp_connections_acquire_seconds_sum','hikaricp_connections_acquire_seconds_count',
                       'lab_policy_lookup_seconds_sum','lab_policy_lookup_seconds_count']:
            summary[role + '_' + metric] = sum(value for key,value in a.items() if key.split('{')[0] == metric) - sum(value for key,value in b.items() if key.split('{')[0] == metric)
    with open(directory / 'attempts.csv') as source:
        attempts = [row for row in csv.DictReader(source) if row['status'] == '202']
    pending = [sum(float(row['ack_ms']) <= second * 1000 for row in attempts)
               - sum(bool(row['committed_observed_ms']) and float(row['committed_observed_ms']) <= second * 1000 for row in attempts)
               for second in range(1, seconds + 1)]
    summary['accepted_pending_by_second'] = pending
    recent = pending[-4:]
    summary['sustained_backlog_growth'] = (len(recent) == 4 and all(a < b for a,b in zip(recent,recent[1:]))
                                            and recent[-1] - recent[0] > max(10, rate * .1))
    summary['name'] = name
    (directory / 'result.json').write_text(json.dumps(summary, indent=2) + '\n')
    return summary

results = []
try:
    h.start('api')
    h.start('prepare')
    h.start('sink')
    stage('warmup', 500, 2)
    highest = 1000
    for rate in [1000, 3000, 5000, 10000]:
        for repeat in range(2):
            result = stage(f'baseline-{rate}-{repeat+1}', rate, 5)
            results.append(result)
        # A generation deficit is also a failed target, not application capacity evidence.
        if any(int(r['generator_missed']) or int(r['errors']) or r['sustained_backlog_growth'] or float(r['drain_ms']) > 1000
               for r in results[-2:]):
            break
        highest = rate
    # Every comparison starts from the exact same default; only one value changes.
    for name, settings in [('batch64k', {'LAB_BATCH':'64KB'}), ('linger0', {'LAB_LINGER_MS':'0'}), ('fetch32k', {'LAB_FETCH_MIN':'32768'}),
                            ('policy-db', {'LAB_POLICY':'db'}), ('policy-redis', {'LAB_POLICY':'redis'}), ('baseline-return', {})]:
        for role in ['api','prepare','sink']:
            h.stop(role)
        for role in ['api','prepare','sink']:
            h.start(role, **settings)
        stage(name + '-warmup', 500, 2)
        for repeat in range(2):
            results.append(stage(f'{name}-{highest}-{repeat+1}', highest, 5))
    (h.EVIDENCE / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    print(json.dumps(results, indent=2), flush=True)
finally:
    (h.EVIDENCE / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    for key in list(h.PROCESSES):
        h.stop(key)
    print('Evidence: ' + str(h.EVIDENCE), flush=True)
