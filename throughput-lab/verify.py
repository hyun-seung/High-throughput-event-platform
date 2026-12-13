#!/usr/bin/env python3
"""Real local services required. Never deletes topics, volumes or service data."""
import json
import os
from pathlib import Path
import subprocess
import shutil
import time
import sys
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parent
EVIDENCE = ROOT / '.test-results' / (os.environ.get('LAB_EVIDENCE_KIND', 'verify') + '-' + time.strftime('%Y%m%d-%H%M%S'))
EVIDENCE.mkdir(parents=True)
JAR = EVIDENCE / "event-lab.jar"
shutil.copyfile(ROOT / "target/event-lab.jar", JAR)
os.environ["LAB_JAR"] = str(JAR)
PROCESSES = {}
JAVA = str(Path(os.environ['JAVA_HOME']) / 'bin/java')

def start(role, suffix='', **settings):
    key = role + suffix
    env = dict(os.environ, LAB_PORT=str({'api': 38080, 'prepare': 38081, 'sink': 38082}[role] + (10 if suffix else 0)),
               LAB_INSTANCE='verify-' + key)
    env.update(settings)
    log = open(EVIDENCE / (key + '-' + str(time.time_ns()) + '.log'), 'w')
    process = subprocess.Popen([JAVA, '-Xms128m', '-Xmx384m', '-jar', str(JAR),
                                '--spring.profiles.active=' + role, '--logging.level.root=WARN'],
                               cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
    log.close()
    PROCESSES[key] = process
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError(f'{key} exited {process.returncode}; see {EVIDENCE}')
        try:
            with urllib.request.urlopen('http://127.0.0.1:' + env['LAB_PORT'] + '/actuator/health', timeout=1) as r:
                if r.status == 200:
                    return process
        except Exception:
            time.sleep(.2)
    raise AssertionError('Startup timeout ' + key)

def stop(key):
    process = PROCESSES.pop(key, None)
    if process and process.poll() is None:
        process.terminate()
        try:
            process.wait(15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

def driver(*args):
    result = subprocess.run(['bash', 'driver.sh', *map(str, args)], cwd=ROOT, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=180)
    with open(EVIDENCE / 'driver.log', 'a') as f:
        f.write(' '.join(map(str, args)) + '\n' + result.stdout + '\n')
    if result.returncode:
        raise AssertionError(f'Driver failed {args}; see {EVIDENCE}/driver.log')
    print(result.stdout[-500:], flush=True)

def sql(query):
    return subprocess.check_output(['docker', 'compose', '-f', 'compose.yaml', 'exec', '-T', 'postgres',
          'psql', '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-U', 'eventlab', '-d', 'eventlab', '-c', query], cwd=ROOT, text=True).strip()

def crashed(process, marker):
    assert process.wait(45) == 91, 'Wrong crash outcome'
    assert marker.exists(), 'Fault never reached'

def rebalance():
    # Keep arrival active while a second instance joins and leaves both groups.
    load_dir = EVIDENCE / 'rebalance-load'
    with open(EVIDENCE / 'rebalance-send.log', 'w') as log:
        sending = subprocess.Popen(['bash', 'driver.sh', 'load', '100', '30', str(load_dir)], cwd=ROOT,
                                   stdout=log, stderr=subprocess.STDOUT)
        start('prepare', '2')
        start('sink', '2')
        membership = subprocess.check_output(['docker','compose','-f','compose.yaml','exec','-T','kafka',
            '/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:29092',
            '--all-groups','--describe','--members'], cwd=ROOT, text=True)
        (EVIDENCE / 'group-members-during.txt').write_text(membership)
        assert sum(line.startswith('lab-prepare-v1 ') for line in membership.splitlines()) == 6, membership
        assert sum(line.startswith('lab-sink-v1 ') for line in membership.splitlines()) == 6, membership
        stop('prepare2')
        stop('sink2')
        assert sending.wait(180) == 0
    props = dict(line.split('=',1) for line in (load_dir / 'summary.properties').read_text().splitlines() if line and not line.startswith('#'))
    assert props['errors'] == '0' and props['completed'] == props['accepted'], props
    return {'case': 'rebalance-join-leave', 'run': props['run'], 'unique': props['completed'], 'generator_missed': props['generator_missed'], 'result': 'pass'}

def main():
    results = []
    try:
        start('api')
        start('prepare')
        start('sink')
        if sys.argv[1:] == ['rebalance']:
            results.append(rebalance())
            return
        run = uuid.uuid4()
        driver('send', run, 1000, 0, False)
        driver('check', run, 1000, 0)
        driver('send', run, 100, 0, False)
        driver('send', run, 10, 0, True)
        driver('check', run, 1000, 10)
        results.append({'case': '1000+100+10', 'run': str(run), 'result': 'pass'})

        stop('prepare')
        batch_run = uuid.uuid4()
        driver('send', batch_run, 60, 0, False)
        driver('send', batch_run, 10, 0, False)
        driver('send', batch_run, 5, 0, True)
        start('prepare')
        driver('check', batch_run, 60, 5)
        results.append({'case': 'queued-same-poll-duplicates-conflicts', 'run': str(batch_run), 'result': 'pass'})

        for role, point in [('prepare', 'after-original'), ('prepare', 'abort-kafka'), ('sink', 'after-history')]:
            stop(role)
            run = uuid.uuid4()
            marker = EVIDENCE / (point + '.marker')
            process = start(role, LAB_FAULT=point, LAB_FAULT_RUN=str(run), LAB_FAULT_MARKER=str(marker))
            driver('send', run, 60, 0, False)
            if point != 'abort-kafka':
                crashed(process, marker)
                before = sql(f"SELECT (SELECT count(*) FROM processing.events WHERE run_id='{run}'),(SELECT count(*) FROM history.completions WHERE run_id='{run}')")
                if point == 'after-original':
                    assert int(before.split('|')[0]) > 0 and before.split('|')[1] == '0', before
                else:
                    assert int(before.split('|')[1]) > 0, before
                driver('lag')
                results.append({'case': point + '-boundary', 'counts': before, 'result': 'pass'})
                stop(role)
                start(role)
            else:
                deadline = time.monotonic() + 45
                while not marker.exists() and time.monotonic() < deadline:
                    time.sleep(.1)
                assert marker.exists(), 'Abort not injected'
            driver('check', run, 60, 0)
            if point == 'abort-kafka':
                driver('visibility', run)
            results.append({'case': point, 'run': str(run), 'result': 'pass'})

        results.append(rebalance())
        print(json.dumps(results, indent=2), flush=True)
    finally:
        for key in list(PROCESSES):
            stop(key)
        (EVIDENCE / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
        print('Evidence: ' + str(EVIDENCE), flush=True)

if __name__ == '__main__':
    main()
