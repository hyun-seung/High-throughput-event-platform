#!/usr/bin/env python3
"""Cache loss/outage must not reset PostgreSQL deduplication."""
import os
import subprocess
import uuid
import urllib.request
os.environ['LAB_EVIDENCE_KIND'] = 'cache'
import verify as h

def redis(*command):
    return subprocess.check_output(['docker','compose','-f','compose.yaml','exec','-T','redis','redis-cli',*command], cwd=h.ROOT, text=True).strip()

def compose(*command):
    subprocess.run(['docker','compose','-f','compose.yaml',*command], cwd=h.ROOT, check=True)

try:
    redis('DEL','lab:policy:synthetic:1')
    h.start('api')
    h.start('prepare', LAB_POLICY='redis')
    h.start('sink')
    run = uuid.uuid4()
    h.driver('send', run, 200, 0, False)
    h.driver('check', run, 200, 0)
    assert redis('GET','lab:policy:synthetic:1') == 'true'
    # Malformed cache state is a miss; it cannot turn a missing policy into permission.
    redis('SET','lab:policy:synthetic:1','invalid')
    h.driver('send', run, 10, 0, False)
    h.driver('check', run, 200, 0)
    assert redis('GET','lab:policy:synthetic:1') == 'true'
    compose('stop','redis')
    h.driver('send', run, 20, 0, False)
    h.driver('check', run, 200, 0)
    compose('start','redis')
    h.driver('send', run, 20, 0, False)
    h.driver('check', run, 200, 0)
    text = urllib.request.urlopen('http://127.0.0.1:38081/actuator/prometheus').read().decode()
    (h.EVIDENCE / 'prepare.prom').write_text(text)
    assert 'lab_policy_cache_total{result="error"}' in text
    assert 'lab_policy_cache_total{result="miss"}' in text
    (h.EVIDENCE / 'result.txt').write_text(f'PASS run={run} unique=200 malformed=DB-fallback outage=DB-fallback Redis-restart=dedup-preserved\n')
    print((h.EVIDENCE / 'result.txt').read_text(), flush=True)
finally:
    compose('start','redis')
    for key in list(h.PROCESSES):
        h.stop(key)
    print('Evidence: ' + str(h.EVIDENCE), flush=True)
