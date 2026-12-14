#!/usr/bin/env python3
"""Offline numeric diagnostic summary. JFR projections come from tools/JfrProbe.java."""
import argparse
import csv
import json
from pathlib import Path


def pressure(path):
    rows = []; current = None; section = None
    for line in path.read_text().splitlines():
        if line.startswith('sample '):
            current = {'epoch_ns': int(line.split()[1])}; rows.append(current)
        elif line.startswith('file '):
            section = line.split()[1]
        elif current is not None:
            parts = line.split()
            if len(parts) == 2 and '=' not in parts[1]:
                current[section + '.' + parts[0]] = float(parts[1])
            elif parts and parts[0] in ['some', 'full']:
                for part in parts[1:]:
                    key, value = part.split('=')
                    current[section + '.' + parts[0] + '.' + key] = float(value)
    return rows


def analyze(source, directory):
    result = json.loads((directory / 'result.json').read_text())
    assert result['diagnostic'] and not result['baseline_candidate']
    plan = dict(line.split('=', 1) for line in (directory / 'plan.properties').read_text().splitlines() if not line.startswith('#'))
    start, end = [int(plan[key]) for key in ['measure_start_epoch_ns', 'measure_end_epoch_ns']]
    out = dict(source=source.name, case=directory.name, diagnostic=True)
    for role in ['api', 'broker', 'driver']:
        records = [row for row in pressure(directory / (role + '-pressure.txt')) if start <= row['epoch_ns'] <= end]
        if len(records) < 2:
            raise ValueError('Insufficient pressure samples')
        first, last = records[0], records[-1]
        span = (last['epoch_ns'] - first['epoch_ns']) / 1e9
        out[role + '_pressure_span_seconds'] = span
        for key, label in [('usage_usec', 'cpu_seconds'), ('nr_periods', 'periods'),
                           ('nr_throttled', 'throttled_periods'), ('throttled_usec', 'throttled_seconds')]:
            value = last['/sys/fs/cgroup/cpu.stat.' + key] - first['/sys/fs/cgroup/cpu.stat.' + key]
            out[role + '_' + label] = value / 1e6 if key.endswith('usec') else value
        for key, label in [('/sys/fs/cgroup/cpu.pressure.some.total', 'cpu_some_fraction'),
                           ('/sys/fs/cgroup/cpu.pressure.full.total', 'cpu_full_fraction'),
                           ('/proc/pressure/cpu.some.total', 'vm_cpu_some_fraction'),
                           ('/proc/pressure/io.full.total', 'vm_io_full_fraction')]:
            out[role + '_' + label] = (last[key] - first[key]) / (span * 1e6)
    for role in ['api', 'broker']:
        with (source / (role + '-events.jsonl')).open() as stream:
            events = [json.loads(line) for line in stream]
        def inside(event):
            return start <= event['epoch_ns'] < end
        for kind, label in [('jdk.GCPhasePause', 'gc_pause'), ('jdk.JavaMonitorEnter', 'monitor'), ('jdk.SocketWrite', 'socket_write')]:
            values = [event['duration_ms'] for event in events if inside(event) and event['type'] == kind]
            out[role + '_' + label + '_count'] = len(values)
            out[role + '_' + label + '_max_ms'] = max(values, default=0)
        # Clip overlapping stop-the-world pauses to the common window; never sum concurrent GC duration.
        out[role + '_gc_pause_overlap_ms'] = sum(max(0, min(end, event['epoch_ns'] + event['duration_ms'] * 1e6) - max(start, event['epoch_ns'])) / 1e6
                                               for event in events if event['type'] == 'jdk.GCPhasePause')
        sender = [event for event in events if inside(event) and 'kafka-producer-network-thread' in event['thread'] and event['type'] == 'jdk.JavaMonitorEnter']
        out[role + '_sender_monitor_max_ms'] = max((event['duration_ms'] for event in sender), default=0)
        registration = [event for event in events if inside(event) and event['type'] == 'jdk.JavaMonitorEnter'
                        and event['stack'] and event['stack'][0] == 'org.apache.coyote.AbstractProtocol$ConnectionHandler.register']
        out[role + '_registration_monitor_count'] = len(registration)
        out[role + '_registration_monitor_max_ms'] = max((event['duration_ms'] for event in registration), default=0)
        # Concurrent waits overlap, including GC/scheduling: this sum is thread-time, never wall time.
        out[role + '_registration_monitor_sum_thread_ms'] = sum(event['duration_ms'] for event in registration)
    broker = [json.loads(line) for line in (source / 'broker-series.jsonl').read_text().splitlines()]
    # Runtime start+uptime is the broker's epoch estimate, avoiding a zero-offset Mac/VM clock assumption.
    def epoch(row):
        m = row['metrics']; return (m['runtime.StartTime'] + m['runtime.Uptime']) * 1e6
    before = max((row for row in broker if epoch(row) <= start), key=epoch)
    after = min((row for row in broker if epoch(row) >= end), key=epoch)
    out['broker_snapshot_span_seconds'] = (epoch(after) - epoch(before)) / 1e9
    selected = [row for row in broker if start <= epoch(row) <= end]
    out['broker_rpc_max_ms'] = max(row['response_epoch_ms'] - row['request_epoch_ms'] for row in selected)
    for phase in ['Total', 'RequestQueue', 'Local', 'Remote', 'ResponseQueue', 'ResponseSend', 'Throttle']:
        prefix = 'produce.' + phase + 'TimeMs.'
        out['produce_' + phase + '_max_before_ms'] = before['metrics'][prefix + 'Max']
        out['produce_' + phase + '_max_after_ms'] = after['metrics'][prefix + 'Max']
        out['produce_' + phase + '_count_delta'] = after['metrics'][prefix + 'Count'] - before['metrics'][prefix + 'Count']
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path)
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    rows = [analyze(args.source, path.parent) for path in sorted(args.source.glob('process-*/result.json'))]
    with args.out.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0])); writer.writeheader(); writer.writerows(rows)
    print(json.dumps({'diagnostic_runs': len(rows), 'output': str(args.out)}))


if __name__ == '__main__':
    main()
