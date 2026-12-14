"""Concurrent, timestamped snapshots; independent of host resource sampling."""
from concurrent.futures import ThreadPoolExecutor
import json
import subprocess
import time
import urllib.request

ROLES = [('api', 38080), ('prepare', 38081), ('sink', 38082)]


def clock_namespace(directory, load_name, stop):
    result = {'verified': False}
    try:
        while not stop.is_set():
            check = subprocess.run(['docker', 'inspect', '--format', '{{.State.Running}}', load_name],
                                   capture_output=True, text=True, timeout=5)
            if check.returncode == 0 and check.stdout.strip() == 'true':
                break
            stop.wait(.05)
        if not stop.is_set():
            offsets = []
            for name in ['event-throughput-lab-api-1', load_name]:
                raw = subprocess.check_output(['docker', 'exec', name, 'cat', '/proc/self/timens_offsets'],
                                              text=True, timeout=5)
                clocks = {fields[0]: (int(fields[1]), int(fields[2]))
                          for fields in (line.split() for line in raw.splitlines())}
                offsets.append(clocks['monotonic'])
            # Separate time namespaces can share the same effective clock via equal offsets.
            result = {'verified': offsets[0] == offsets[1],
                      'scope': 'pinned-Linux-JRE-equal-monotonic-offsets',
                      'monotonic_offsets_ns': [seconds*10**9+nanos for seconds, nanos in offsets]}
    except Exception as error:
        result['error'] = type(error).__name__
    (directory / 'clock-namespace.json').write_text(json.dumps(result))


def capture(directory, suffix):
    def scrape(role, port):
        stamp = {'request_epoch_ns': time.time_ns()}
        try:
            with urllib.request.urlopen(f'http://127.0.0.1:{port}/actuator/prometheus', timeout=3) as response:
                data = response.read()
            stamp['response_epoch_ns'] = time.time_ns()
            (directory / f'{role}-{suffix}.prom').write_bytes(data)
        except Exception as error:
            stamp.update(response_epoch_ns=time.time_ns(), error=type(error).__name__)
        return role, stamp
    with ThreadPoolExecutor(max_workers=3) as pool:
        pending = [pool.submit(scrape, role, port) for role, port in ROLES]
        stamps = dict(future.result() for future in pending)
    (directory / f'{suffix}-timestamps.json').write_text(json.dumps(stamps))
    return stamps


def plan(directory):
    path = directory / 'plan.properties'
    if path.exists():
        return dict(line.split('=', 1) for line in path.read_text().splitlines()
                    if line and not line.startswith('#'))
    log = directory / 'driver.log'
    if log.exists():
        for line in log.read_text().splitlines():
            if line.startswith('PLAN '):
                _, origin, warm, seconds = line.split()
                return {'origin_epoch_ns': origin, 'warm_seconds': warm, 'seconds': seconds,
                        'measure_start_epoch_ns': str(int(origin) + int(warm) * 10**9),
                        'measure_end_epoch_ns': str(int(origin) + (int(warm) + int(seconds)) * 10**9)}
    return None


def collect(directory, stop):
    try:
        experiment = None
        while not stop.is_set() and experiment is None:
            experiment = plan(directory)
            if experiment is None:
                stop.wait(.02)
        if experiment is None:
            return
        start = int(experiment['measure_start_epoch_ns'])
        origin = int(experiment['origin_epoch_ns'])
        # The producer has been initialized before PLAN; warm the exporter with its meters present.
        capture(directory, 'warmup-1')
        deadlines = [('warmup-2', origin + (start - origin) // 2),
                     ('before', start), ('after', int(experiment['measure_end_epoch_ns']))]
        for suffix, deadline in deadlines:
            while not stop.is_set() and time.time_ns() < deadline:
                stop.wait(min(.01, (deadline - time.time_ns()) / 1e9))
            if stop.is_set():
                return
            capture(directory, suffix)
    except Exception as error:
        (directory / 'observation-error.json').write_text(json.dumps({'error': type(error).__name__}))


def quality(directory, start_ms, seconds, request_limit_ms=100, response_limit_ms=250):
    details = []
    valid = not (directory / 'observation-error.json').exists()
    start = int(start_ms) * 1_000_000
    for suffix, deadline in [('before', start), ('after', start + int(seconds) * 10**9)]:
        path = directory / f'{suffix}-timestamps.json'
        if not path.exists():
            valid = False
            continue
        stamps = json.loads(path.read_text())
        for role, _ in ROLES:
            stamp = stamps.get(role, {})
            if 'request_epoch_ns' not in stamp or 'response_epoch_ns' not in stamp or 'error' in stamp:
                valid = False
                continue
            offset = (stamp['request_epoch_ns'] - deadline) / 1e6
            duration = (stamp['response_epoch_ns'] - stamp['request_epoch_ns']) / 1e6
            passed = -1 <= offset <= request_limit_ms and 0 <= duration <= response_limit_ms
            valid = valid and passed
            details.append({'role': role, 'boundary': suffix, 'request_offset_ms': offset,
                            'response_ms': duration, 'valid': passed})
    for suffix in ['warmup-1', 'warmup-2']:
        path = directory / f'{suffix}-timestamps.json'
        if not path.exists():
            valid = False
            continue
        stamps = json.loads(path.read_text())
        valid = valid and all(role in stamps and 'error' not in stamps[role]
                              and stamps[role]['response_epoch_ns'] < start for role, _ in ROLES)
    return {'valid': valid, 'request_limit_ms': request_limit_ms,
            'response_limit_ms': response_limit_ms, 'boundaries': details}
