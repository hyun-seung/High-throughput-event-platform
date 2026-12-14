"""Opt-in tail diagnosis. Never used by baseline runs; write only numeric metrics."""
import json
import math
import subprocess
import threading
import time
import urllib.request

PREFIXES = ('lab_admission_', 'kafka_producer_record_queue_time_',
            'kafka_producer_request_latency_', 'kafka_producer_bufferpool_wait_',
            'kafka_producer_record_send_', 'kafka_producer_record_error_',
            'kafka_producer_produce_throttle_time_', 'jvm_gc_pause_',
            'jvm_gc_memory_allocated_bytes_', 'process_cpu_time_', 'process_uptime_')


def numeric(text):
    result = {}
    for line in text.splitlines():
        if not line.startswith(PREFIXES):
            continue
        try:
            key, raw = line.rsplit(' ', 1)
            value = float(raw)
            if math.isfinite(value):
                result[key] = value
        except ValueError:
            pass
    return result


def collect(directory, stop):
    with (directory / 'api-series.jsonl').open('w') as out:
        while not stop.is_set():
            record = {'request_epoch_ns': time.time_ns()}
            started = time.monotonic()
            try:
                with urllib.request.urlopen('http://127.0.0.1:38080/actuator/prometheus', timeout=2) as response:
                    record['metrics'] = numeric(response.read().decode())
            except Exception as error:
                record['error'] = type(error).__name__
            record['response_epoch_ns'] = time.time_ns()
            out.write(json.dumps(record) + '\n')
            out.flush()
            stop.wait(max(0, .5 - (time.monotonic() - started)))


def resources(directory, load_name, stop):
    """Small shells in owned containers; numeric cgroup/VM counters, no process arguments."""
    def record(role, container):
        script = """while read -r tick; do
printf 'sample '; date +%s%N
for f in /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/cpu.pressure /sys/fs/cgroup/memory.pressure /sys/fs/cgroup/io.pressure /proc/pressure/cpu /proc/pressure/memory /proc/pressure/io; do
printf 'file %s\\n' "$f"; cat "$f"
done
done"""
        while not stop.is_set():
            check = subprocess.run(['docker', 'inspect', '--format', '{{.State.Running}}', container], capture_output=True, text=True)
            if check.returncode == 0 and check.stdout.strip() == 'true':
                break
            stop.wait(.2)
        if stop.is_set():
            return
        with (directory / f'{role}-pressure.txt').open('w') as out:
            process = subprocess.Popen(['docker', 'exec', '-i', container, 'sh', '-c', script],
                                       stdin=subprocess.PIPE, stdout=out, stderr=subprocess.DEVNULL)
            try:
                while not stop.is_set() and process.poll() is None:
                    process.stdin.write(b'\n'); process.stdin.flush()
                    stop.wait(.5)
            except BrokenPipeError:
                pass
            finally:
                # EOF ends the in-container shell too; terminating only docker exec can orphan it.
                try:
                    process.stdin.close()
                except BrokenPipeError:
                    pass
                try:
                    process.wait(5)
                except subprocess.TimeoutExpired:
                    process.terminate(); process.wait()
    workers = [threading.Thread(target=record, args=(role, name)) for role, name in
               [('api', 'event-throughput-lab-api-1'), ('broker', 'event-throughput-lab-kafka-1'), ('driver', load_name)]]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
