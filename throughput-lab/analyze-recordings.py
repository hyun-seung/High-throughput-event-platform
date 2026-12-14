#!/usr/bin/env python3
"""Offline analysis of existing synthetic recordings. No services or network calls."""
import argparse
import csv
import json
import math
from pathlib import Path


def metrics(path):
    result = {}
    for line in path.read_text().splitlines():
        if line and not line.startswith('#'):
            key, value = line.rsplit(' ', 1)
            result[key] = float(value)
    return result


def total(values, name, labels=()):
    return sum(v for k, v in values.items()
               if k.split('{')[0] == name and all(label in k for label in labels))


def delta(before, after, name, labels=()):
    value = total(after, name, labels) - total(before, name, labels)
    if value < -1e-6:
        raise ValueError('Counter decreased: ' + name)
    return max(0, value)


def mean_ms(before, after, name, labels=()):
    count = delta(before, after, name + '_count', labels)
    return 1000 * delta(before, after, name + '_sum', labels) / count if count else ''


def single_gauge(values, name):
    samples = [v for k, v in values.items() if k.split('{')[0] == name]
    return samples[0] if len(samples) == 1 else ''


def percentile(values, fraction):
    return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)] if values else ''


def intervals(changes, end, limit):
    """Integrate request lifetimes, including warm requests crossing zero."""
    current = 0
    at = 0.0
    area = full = 0.0
    peak = 0
    for instant, change in sorted(changes):
        if instant < 0:
            current += change
            continue
        if instant > end:
            break
        duration = instant - at
        area += current * duration
        if current >= limit:
            full += duration
        peak = max(peak, current)
        current += change
        at = instant
    area += current * (end - at)
    if current >= limit:
        full += end - at
    return area / end, full / end, max(peak, current)


def analyze(case, recorded):
    result = json.loads((case / 'result.json').read_text())
    seconds = int(result['seconds'])
    end = seconds * 1000
    rate = int(result['rate'])
    warm = int(result['warm_seconds'])
    slots = int(result['driver_slots'])
    rows = list(csv.DictReader((case / 'attempts.csv').open()))
    assert len(rows) == int(result['attempted'])
    assert sum(r['status'] == '202' for r in rows) == int(result['accepted'])
    issued = {int(r['index']) for r in rows}
    missing = sum(i not in issued for i in range(rate * warm, rate * (warm + seconds)))
    assert missing == int(result['measurement_missed'])
    changes, http, completion, paired, tails = [], [], [], [], []
    for r in rows:
        start, ack = float(r['start_ms']), float(r['ack_ms'])
        changes += [(start, 1), (ack, -1)]
        if 0 <= start < end:
            http.append(ack - start)
            if r['committed_observed_ms']:
                observed = float(r['committed_observed_ms'])
                completion.append(observed - start)
                paired.append(observed < ack)
                tails.append(observed - ack)
    average, full, peak = intervals(changes, end, slots)
    assert peak <= slots
    out = {k: recorded[k] for k in ['source', 'case', 'comparison', 'http_client',
                                   'http_engine', 'db_write', 'policy', 'producer_batch']}
    out.update(target_tps=rate, seconds=seconds, warm_seconds=warm,
               stage_pass=result['stable'], ack_tps=result['ack_tps'],
               completion_tps=result['unique_completion_tps'], measurement_missed=missing,
               driver_slots=slots, http_inflight_mean=average, http_inflight_peak=peak,
               http_inflight_full_fraction=full, http_cohort=len(http),
               http_p95_ms=percentile(http, .95), completion_p95_ms=percentile(completion, .95),
               observed_before_http_ack_fraction=sum(paired) / len(paired) if paired else '',
               observed_minus_ack_p50_ms=percentile(tails, .5),
               generator_cpu_seconds=result['generator_cpu_seconds'])
    # Reconcile independent calculations with the existing driver summaries.
    assert abs(out['http_p95_ms'] - float(result['http_p95_ms'])) < .001
    assert abs(out['completion_p95_ms'] - float(result['completion_p95_ms'])) < .001
    start_epoch_ms = int(result['measurement_epoch_ms'])
    stamps = {name: json.loads((case / (name + '-timestamps.json')).read_text())
              for name in ['before', 'after']}
    for role in ['api', 'prepare', 'sink']:
        before, after = [metrics(case / (role + '-' + suffix + '.prom'))
                         for suffix in ['before', 'after']]
        required = ['process_uptime_seconds', 'process_cpu_time_ns_total',
                    'jvm_gc_pause_seconds_sum', 'jvm_gc_memory_allocated_bytes_total',
                    'hikaricp_connections_timeout_total']
        if role == 'api':
            required += ['kafka_producer_bufferpool_wait_time_ns_total',
                         'kafka_producer_record_error_total', 'spring_kafka_template_seconds_count']
        else:
            required += ['lab_db_batch_seconds_count', 'lab_processing_batch_seconds_count']
        for snapshot in [before, after]:
            names = {k.split('{')[0] for k in snapshot}
            if not set(required) <= names:
                raise ValueError('Required metrics missing for ' + role)
        duration = delta(before, after, 'process_uptime_seconds')
        assert duration > 0
        values = {'metric_window_seconds': duration,
                  'cpu_seconds': delta(before, after, 'process_cpu_time_ns_total') / 1e9,
                  'gc_pause_seconds': delta(before, after, 'jvm_gc_pause_seconds_sum'),
                  'gc_pause_count': delta(before, after, 'jvm_gc_pause_seconds_count'),
                  'allocated_estimate_mib': delta(before, after, 'jvm_gc_memory_allocated_bytes_total') / 1048576,
                  'hikari_acquire_ms': mean_ms(before, after, 'hikaricp_connections_acquire_seconds'),
                  'hikari_timeouts': delta(before, after, 'hikaricp_connections_timeout_total')}
        values['gc_pause_fraction'] = values['gc_pause_seconds'] / duration
        values['gc_pause_mean_ms'] = (1000 * values['gc_pause_seconds'] / values['gc_pause_count']
                                     if values['gc_pause_count'] else 0)
        for suffix in ['before', 'after']:
            stamp = stamps[suffix][role]
            values['scrape_' + suffix + '_ms'] = (stamp['response_epoch_ns'] - stamp['request_epoch_ns']) / 1e6
            planned = start_epoch_ms + (seconds * 1000 if suffix == 'after' else 0)
            values['scrape_' + suffix + '_request_offset_ms'] = stamp['request_epoch_ns'] / 1e6 - planned
        if role == 'api':
            values.update(
                template_send_ms=mean_ms(before, after, 'spring_kafka_template_seconds', ('result="success"',)),
                http_server_202_ms=mean_ms(before, after, 'http_server_requests_seconds', ('method="POST"', 'status="202"')),
                kafka_record_sends=delta(before, after, 'kafka_producer_record_send_total'),
                kafka_buffer_wait_ms=delta(before, after, 'kafka_producer_bufferpool_wait_time_ns_total') / 1e6,
                kafka_record_errors=delta(before, after, 'kafka_producer_record_error_total'),
                kafka_queue_avg_snapshot_ms=single_gauge(after, 'kafka_producer_record_queue_time_avg'),
                kafka_request_avg_snapshot_ms=single_gauge(after, 'kafka_producer_request_latency_avg'))
        else:
            labels = ('stage="' + role + '"',)
            batches = delta(before, after, 'lab_processing_batch_seconds_count', labels)
            records = delta(before, after, 'lab_batch_records_sum', labels)
            values.update(records=records, processing_batches=batches,
                          db_batches=delta(before, after, 'lab_db_batch_seconds_count', labels),
                          observed_rps=records / duration,
                          batch_records=records / batches if batches else '',
                          batch_ms=mean_ms(before, after, 'lab_processing_batch_seconds', labels))
            values['record_ms'] = (values['batch_ms'] * batches / records) if records else ''
            for name in ['batch', 'insert', 'compare', 'commit_boundary']:
                values['db_' + name + '_ms'] = mean_ms(before, after, 'lab_db_' + name + '_seconds', labels)
                values['db_' + name + '_record_ms'] = (
                    1000 * delta(before, after, 'lab_db_' + name + '_seconds_sum', labels) / records
                    if records else '')
            # This residual includes dispatch/digest/output wait; it is not pure Kafka wait.
            values['non_db_batch_ms'] = values['batch_ms'] - values['db_batch_ms']
        out.update({role + '_' + key: value for key, value in values.items()})
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--recordings', type=Path, default=Path(__file__).resolve().parent / '.test-results')
    parser.add_argument('--index', type=Path, default=Path(__file__).resolve().parent / 'measurements/2026-12-14-steady.csv')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    with args.index.open() as handle:
        selected = [r for r in csv.DictReader(handle)
                    if r['qualification'] == 'journal-v2' and r['http_client'] == 'nio' and r['warm_seconds'] == '30']
    results = []
    for row in selected:
        case = (args.recordings / row['source'] / row['case']).resolve()
        if not case.is_relative_to(args.recordings.resolve()):
            raise ValueError('Recording path escaped input root')
        results.append(analyze(case, row))
    if not results:
        raise ValueError('No matching finalized recordings')
    with args.output.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(results[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(results)
    print('Analyzed', len(results), 'existing recordings; source counts and latency percentiles reconciled.')


if __name__ == '__main__':
    main()
