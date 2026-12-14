#!/usr/bin/env python3
"""Offline protocol-4 export. Reconcile raw request times; no service calls or raw IDs in output."""
import argparse
import csv
import json
import math
from pathlib import Path


def percentile(values, fraction):
    return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)]


def metrics(path):
    values = {}
    for line in path.read_text().splitlines():
        if line and not line.startswith('#'):
            key, value = line.rsplit(' ', 1)
            values[key] = float(value)
    return values


def total(values, name):
    return sum(value for key, value in values.items() if key.split('{')[0] == name)


def analyze(directory):
    result = json.loads((directory / 'result.json').read_text())
    assert result['measurement_protocol'] == '4'
    rows = list(csv.DictReader((directory / 'attempts.csv').open()))
    assert len(rows) == int(result['attempted']) == int(result['accepted'])
    rate, warm, seconds = (int(result[key]) for key in ['rate', 'warm_seconds', 'seconds'])
    end = seconds * 1000
    indices = {int(row['index']) for row in rows}
    assert sum(i not in indices for i in range(rate * warm, rate * (warm + seconds))) == int(result['measurement_missed'])
    cohort = [row for row in rows if 0 <= float(row['start_ms']) < end]
    assert all(row['status'] == '202' and row['committed_observed_ms'] for row in rows)
    http, callback, response, completion = [], [], [], []
    for row in cohort:
        start, ack, producer, observed = [float(row[key]) for key in ['start_ms', 'ack_ms', 'producer_ack_ms', 'committed_observed_ms']]
        assert start <= producer <= ack and observed >= start
        http.append(ack - start); callback.append(producer - start)
        response.append(ack - producer); completion.append(observed - start)
    for values, prefix in [(http, 'http'), (callback, 'to_producer_callback'),
                           (response, 'callback_to_http_202'), (completion, 'completion')]:
        assert abs(percentile(values, .99) - float(result[prefix + '_p99_ms'])) < .001
    changes = sorted([(float(row['start_ms']), 1) for row in rows] + [(float(row['ack_ms']), -1) for row in rows])
    current = 0; previous = 0; full = 0
    for at, change in changes:
        if at < 0:
            current += change
            continue
        boundary = min(end, at)
        if current >= int(result['driver_slots']):
            full += boundary - previous
        if at > end:
            break
        current += change; previous = at
    else:
        if current >= int(result['driver_slots']):
            full += end - previous
    keys = ['rate', 'warm_seconds', 'seconds', 'producer_ack_tps', 'http_202_tps', 'unique_completion_tps',
            'attempted', 'measurement_missed', 'missed_inflight', 'missed_scheduler', 'errors', 'stable',
            'callback_coverage', 'clock_ordering_errors', 'clock_drift_bound_ms', 'lag_after_drain',
            'http_p95_ms', 'http_p99_ms', 'to_producer_callback_p99_ms', 'callback_to_http_202_p99_ms',
            'completion_p99_ms', 'generator_cpu_seconds']
    out = dict(source=directory.parent.name, case=directory.name,
               profile='diagnostic' if result.get('diagnostic') else 'baseline', codec=result['codec'])
    out.update({key: result[key] for key in keys})
    out.update(cohort=len(cohort), http_over_100ms=sum(value > 100 for value in http),
               callback_over_100ms=sum(value > 100 for value in callback),
               driver_full_fraction=full / end, observation_window_valid=result['observation_window']['valid'])
    for role in ['api', 'prepare', 'sink']:
        for key in (['cpu_seconds', 'send_call_ms', 'send_completion_ms', 'http_lifecycle_ms', 'gc_pause_seconds', 'allocated_estimate_mib']
                    if role == 'api' else ['cpu_seconds', 'observed_rps', 'batch_ms', 'batch_records', 'record_ms']):
            out[role + '_' + key] = result[role][key]
    before, after = [metrics(directory / ('api-' + suffix + '.prom')) for suffix in ['before', 'after']]
    for key in ['kafka_producer_record_queue_time_max', 'kafka_producer_request_latency_max']:
        for suffix, values in [('before', before), ('after', after)]:
            out[key + '_' + suffix + '_ms'] = total(values, key)
    out['producer_buffer_wait_delta_ms'] = (total(after, 'kafka_producer_bufferpool_wait_time_ns_total') - total(before, 'kafka_producer_bufferpool_wait_time_ns_total')) / 1e6
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('sources', nargs='+', type=Path)
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    rows = [analyze(path.parent) for source in args.sources for path in sorted(source.glob('process-pending-*/result.json'))]
    assert rows
    with args.out.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader(); writer.writerows(rows)
    print(json.dumps({'reconciled_runs': len(rows), 'baseline_passed': sum(r['profile'] == 'baseline' and r['stable'] for r in rows),
                      'diagnostic_runs': sum(r['profile'] == 'diagnostic' for r in rows)}))


if __name__ == '__main__':
    main()
