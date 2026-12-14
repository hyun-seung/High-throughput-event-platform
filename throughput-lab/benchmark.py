#!/usr/bin/env python3
"""Steady stream, independent observation, numeric host telemetry; lab services only."""
import argparse
import hashlib
import shutil
import csv
import json
import os
from pathlib import Path
import subprocess
import threading
import time
import urllib.request
import observation
import diagnostics
os.environ['LAB_EVIDENCE_KIND']='steady'
import verify as h

RUNTIME='host'
RUNTIME_ENV={}
SETTINGS={}
DIAGNOSTIC=False

def compose(*args,env=None):
    files=['-f','compose.diagnostics.yaml'] if DIAGNOSTIC else []
    return ['docker','compose','-f','compose.yaml','-f','compose.runtime.yaml',*files,*map(str,args)]

def docker_resources(directory,load_name,stop):
    names=['event-throughput-lab-'+role+'-1' for role in ['api','prepare','sink','kafka','postgres','redis']]+[load_name]
    with (directory/'containers.jsonl').open('w') as out:
        while not stop.is_set():
            check=subprocess.run(['docker','inspect','--format','{{.Id}}',load_name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            if check.returncode==0:break
            stop.wait(.2)
        if stop.is_set():return
        process=subprocess.Popen(['docker','stats','--format','{{json .}}',*names],stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True)
        def finish():
            stop.wait()
            if process.poll() is None:process.terminate()
        threading.Thread(target=finish,daemon=True).start()
        for line in process.stdout:
            try:
                # Docker may prefix terminal clear sequences; keep only its JSON object.
                record=json.JSONDecoder().raw_decode(line[line.index('{'):])[0];out.write(json.dumps({'epoch_ms':time.time()*1000,'stats':record})+'\n');out.flush()
            except (ValueError,json.JSONDecodeError):pass
        process.wait()


def properties(path):
    return dict(line.split('=',1) for line in path.read_text().splitlines() if line and not line.startswith('#'))


def cpu_seconds(value):
    parts=value.replace('-',':').split(':')
    seconds=0.
    for part in parts:
        seconds=seconds*60+float(part)
    return seconds


def monitor(directory,driver,stop):
    previous={};previous_at=time.monotonic()
    with (directory/'host.jsonl').open('w') as out:
        while not stop.is_set():
            now=time.time()
            snapshot={'epoch_ms':now*1000}
            try:
                text=subprocess.check_output(['ps','-axo','pid=,time=,rss='],text=True,timeout=5)
                processes={int(p):{'cpu':cpu_seconds(cpu),'rss_kib':int(rss)} for p,cpu,rss in (line.split() for line in text.splitlines() if len(line.split())==3)}
                elapsed=time.monotonic()-previous_at
                known={role:p.pid for role,p in h.PROCESSES.items()}
                known['generator' if RUNTIME=='host' else 'driver_launcher']=driver.pid
                ready=directory/'observer.ready'
                if ready.exists() and RUNTIME=='host':known['observer']=int(ready.read_text())
                excluded=set(known.values())|{os.getpid()}
                snapshot['processes']={role:processes.get(pid,{}) for role,pid in known.items()}
                snapshot['other_process_cpu_percent']=sum(max(0,p['cpu']-previous.get(pid,p)['cpu']) for pid,p in processes.items() if pid not in excluded)/elapsed*100
                snapshot['host_total_rss_kib']=sum(p['rss_kib'] for p in processes.values())
                previous=processes;previous_at=time.monotonic()
            except Exception as error:snapshot['error']=str(error)
            out.write(json.dumps(snapshot)+'\n');out.flush();stop.wait(.5)


def metrics(path):
    result={}
    for line in path.read_text().splitlines():
        if line and not line.startswith('#'):
            key,value=line.rsplit(' ',1)
            try:result[key]=float(value)
            except ValueError:pass
    return result


def stage(name,rate,seconds,mode='process-pending',poll=50,echo=False,warm=5):
    directory=h.EVIDENCE/name;directory.mkdir()
    env=dict(os.environ,**SETTINGS)
    env.update(LAB_OBSERVATION=mode,LAB_OBSERVE_MS=str(poll),LAB_WARM_SECONDS=str(warm),LAB_CLOCK_DOMAIN="same-host")
    if echo:env['LAB_URL']='http://127.0.0.1:38100'
    load_name='event-lab-load-'+str(time.time_ns())
    command=['bash','driver.sh','measure',str(rate),str(seconds),str(directory)]
    if RUNTIME=='docker':
        env.update(RUNTIME_ENV);env.update(LAB_OBSERVATION=mode,LAB_OBSERVE_MS=str(poll),LAB_WARM_SECONDS=str(warm))
        command=compose('run','--rm','--no-deps','--name',load_name,'driver','measure',rate,seconds,'/evidence/'+name)
    with (directory/'driver.log').open('w') as log:
        process=subprocess.Popen(command,cwd=h.ROOT,env=env,stdout=log,stderr=subprocess.STDOUT)
        stop=threading.Event();sampler=None;docker_sampler=None;window_sampler=None;clock_sampler=None;tail_sampler=None;pressure_sampler=None
        if not echo:
            sampler=threading.Thread(target=monitor,args=(directory,process,stop));sampler.start()
            window_sampler=threading.Thread(target=observation.collect,args=(directory,stop));window_sampler.start()
            if DIAGNOSTIC:
                tail_sampler=threading.Thread(target=diagnostics.collect,args=(directory,stop));tail_sampler.start()
                pressure_sampler=threading.Thread(target=diagnostics.resources,args=(directory,load_name,stop));pressure_sampler.start()
            if RUNTIME=='docker':
                clock_sampler=threading.Thread(target=observation.clock_namespace,args=(directory,load_name,stop));clock_sampler.start()
                docker_sampler=threading.Thread(target=docker_resources,args=(directory,load_name,stop));docker_sampler.start()
        try:
            code=process.wait(210)
            if code:raise AssertionError(f'{name} driver exited {code}; see {directory}')
        finally:
            if process.poll() is None:process.kill();process.wait()
            stop.set()
            if sampler:sampler.join()
            if window_sampler:window_sampler.join()
            if clock_sampler:clock_sampler.join()
            if docker_sampler:docker_sampler.join()
            if tail_sampler:tail_sampler.join()
            if pressure_sampler:pressure_sampler.join()
    result=properties(directory/'summary.properties');result.update(name=name,runtime=RUNTIME,settings=SETTINGS,diagnostic=DIAGNOSTIC,baseline_candidate=not DIAGNOSTIC)
    if (directory/'observer.properties').exists():result['observer']=properties(directory/'observer.properties')
    clock_file=directory/'clock-namespace.json'
    result['time_namespace_verified']=(json.loads(clock_file.read_text()).get('verified',False) if clock_file.exists() else RUNTIME=='host')
    if mode!='off':
        rows=list(csv.DictReader((directory/'attempts.csv').open()))
        accepted=[r for r in rows if r['status']=='202']
        # Warm data completing inside the common steady window belongs to its throughput.
        buckets=[];pending=[];producer_pending=[]
        for second in range(seconds+1):
            boundary=second*1000
            ack=sum(float(r['ack_ms'])<boundary for r in accepted)
            completed=sum(bool(r['committed_observed_ms']) and float(r['committed_observed_ms'])<boundary for r in rows)
            pending.append(ack-completed)
            callbacks=sum(bool(r.get('producer_ack_ms')) and float(r['producer_ack_ms'])<boundary for r in accepted)
            producer_pending.append(callbacks-completed)
            if second:
                buckets.append(sum(bool(r['committed_observed_ms']) and (second-1)*1000<=float(r['committed_observed_ms'])<boundary for r in rows))
        result['completion_buckets']=buckets;result['pending_by_second']=pending
        result['producer_pending_by_second']=producer_pending
        delta=pending[-1]-pending[0]
        result['pending_growth_per_second']=delta/seconds
        result['flow_pass']=(int(result['measurement_missed'])==0 and int(result['errors'])==0
                          and float(result['http_202_tps'])>=rate*.99 and float(result['producer_ack_tps'])>=rate*.99
                          and float(result['unique_completion_tps'])>=rate*.99
                          and result['time_namespace_verified'] and float(result['callback_coverage'])==1 and int(result['clock_ordering_errors'])==0
                          and result['clock_domain'] in ['same-vm','same-host']
                          and float(result['clock_uncertainty_ms'])<=1 and float(result['clock_drift_bound_ms'])<=5
                          and delta<=max(10,rate*.05) and producer_pending[-1]-producer_pending[0]<=max(10,rate*.05)
                          and int(result['lag_after_drain'])==0)
    if not echo:
        result['observation_window']=observation.quality(directory,result['measurement_epoch_ms'],seconds)
    codec=SETTINGS.get('LAB_CODEC',os.environ.get('LAB_CODEC','lz4'))
    result['codec']=codec;result['codec_verified']=True
    for role in ['api','prepare','sink']:
        before=directory/f'{role}-before.prom';after=directory/f'{role}-after.prom'
        if before.exists() and after.exists():
            if result['run'] in before.read_text()+after.read_text():raise AssertionError('Run ID appeared in metric labels')
            b,a=metrics(before),metrics(after)
            if role in ['api','prepare']:
                key='lab_producer_codec{codec="'+codec+'"}'
                result['codec_verified']=result['codec_verified'] and a.get(key)==1 and b.get(key)==1
            uptime_duration=a['process_uptime_seconds']-b['process_uptime_seconds']
            stamps={suffix:json.loads((directory/f'{suffix}-timestamps.json').read_text())[role] for suffix in ['before','after']}
            midpoints={suffix:(stamp['request_epoch_ns']+stamp['response_epoch_ns'])/2 for suffix,stamp in stamps.items()}
            duration=(midpoints['after']-midpoints['before'])/1e9
            row={'window_seconds':duration,'window_time_basis':'scrape_midpoint','uptime_window_seconds':uptime_duration,
                 'cpu_seconds':(a['process_cpu_time_ns_total']-b['process_cpu_time_ns_total'])/1e9}
            if role!='api':
                def diff(metric):return a.get(f'{metric}{{stage="{role}"}}',0)-b.get(f'{metric}{{stage="{role}"}}',0)
                count=diff('lab_batch_records_sum');batches=diff('lab_processing_batch_seconds_count');elapsed=diff('lab_processing_batch_seconds_sum')*1000
                row.update(records=count,observed_rps=count/duration,batch_ms=elapsed/batches if batches else 0,batch_records=count/batches if batches else 0,record_ms=elapsed/count if count else 0)
            if role=='api':
                def total(values,name):return sum(v for k,v in values.items() if k.split('{')[0]==name)
                for phase in ['body_read','send_call','send_completion','http_lifecycle']:
                    prefix='lab_admission_'+phase+'_seconds'
                    count=total(a,prefix+'_count')-total(b,prefix+'_count')
                    elapsed=total(a,prefix+'_sum')-total(b,prefix+'_sum')
                    row[phase+'_ms']=1000*elapsed/count if count else None
                row['gc_pause_seconds']=total(a,'jvm_gc_pause_seconds_sum')-total(b,'jvm_gc_pause_seconds_sum')
                row['allocated_estimate_mib']=(total(a,'jvm_gc_memory_allocated_bytes_total')-total(b,'jvm_gc_memory_allocated_bytes_total'))/1048576
                row['compression_ratio_snapshot']=next((v for k,v in a.items() if k.startswith('kafka_producer_compression_rate_avg{')),None)
            result[role]=row
        elif not echo:
            result['codec_verified']=False
    if not echo and mode!='off':
        result['stable']=result['flow_pass'] and result['observation_window']['valid'] and result['codec_verified']
    (directory/'result.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({k:result.get(k) for k in ['name','producer_ack_tps','http_202_tps','unique_completion_tps','measurement_missed','errors','flow_pass','stable','codec_verified']}),flush=True)
    return result


def main():
    global RUNTIME,RUNTIME_ENV,SETTINGS,DIAGNOSTIC
    parser=argparse.ArgumentParser()
    parser.add_argument('--rates',default='1000')
    parser.add_argument('--modes',default='process-pending')
    parser.add_argument('--seconds',type=int,default=10)
    parser.add_argument('--warm',type=int,default=5)
    parser.add_argument('--repeat',type=int,default=1)
    parser.add_argument('--poll',type=int,default=50)
    parser.add_argument('--runtime',choices=['host','docker'],default='host')
    parser.add_argument('--echo',action='store_true')
    parser.add_argument('--setting',action='append',default=[])
    parser.add_argument('--diagnostic',action='store_true',help='Separate diagnostic profile: numeric JMX, 500ms API scrapes, API/broker JFR')
    args=parser.parse_args();results=[]
    settings=dict(value.split('=',1) for value in args.setting)
    RUNTIME=args.runtime;SETTINGS=settings;DIAGNOSTIC=args.diagnostic
    if DIAGNOSTIC and (RUNTIME!='docker' or args.echo):parser.error('--diagnostic requires Docker without --echo')
    RUNTIME_ENV=dict(os.environ,LAB_RUNTIME_JAR=str(h.JAR),LAB_EVIDENCE_DIR=str(h.EVIDENCE),**settings)
    try:
        if args.echo:
            log=(h.EVIDENCE/'echo.log').open('w')
            process=subprocess.Popen(['bash','driver.sh','echo'],cwd=h.ROOT,stdout=log,stderr=subprocess.STDOUT)
            h.PROCESSES['echo']=process;log.close();time.sleep(2)
        elif RUNTIME=='docker':
            context=h.EVIDENCE/'image-context';context.mkdir()
            shutil.copyfile(h.JAR,context/'event-lab.jar')
            for filename in ['driver.sh','driver-logback.xml','Dockerfile.runtime']:
                shutil.copyfile(h.ROOT/filename,context/('Dockerfile' if filename=='Dockerfile.runtime' else filename))
            fingerprint=hashlib.sha256(b''.join((context/name).read_bytes() for name in ['event-lab.jar','driver.sh','driver-logback.xml','Dockerfile'])).hexdigest()[:16]
            RUNTIME_ENV['LAB_RUNTIME_IMAGE']='event-throughput-lab:'+fingerprint
            with (h.EVIDENCE/'image-build.log').open('w') as log:
                subprocess.run(['docker','build','-t',RUNTIME_ENV['LAB_RUNTIME_IMAGE'],str(context)],cwd=h.ROOT,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=240)
            (h.EVIDENCE/'runtime.json').write_text(json.dumps({'image':RUNTIME_ENV['LAB_RUNTIME_IMAGE'],'settings':settings,
                'diagnostic':DIAGNOSTIC,'jar_sha256':hashlib.sha256(h.JAR.read_bytes()).hexdigest()},indent=2))
            with (h.EVIDENCE/'startup.log').open('w') as log:
                subprocess.run(compose('up','-d','api','prepare','sink'),cwd=h.ROOT,env=RUNTIME_ENV,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=240)
            names=['event-throughput-lab-'+role+'-1' for role in ['api','prepare','sink','kafka','postgres','redis']]
            template='{"name":{{json .Name}},"cpu_quota_nanos":{{.HostConfig.NanoCpus}},"memory_bytes":{{.HostConfig.Memory}},"command":{{json .Config.Cmd}},"image":{{json .Config.Image}}}'
            limits=subprocess.check_output(['docker','inspect','--format',template,*names],text=True)
            (h.EVIDENCE/'runtime-limits.json').write_text(json.dumps([json.loads(line) for line in limits.splitlines()],indent=2))
            for port in [38080,38081,38082]:
                deadline=time.monotonic()+180
                while True:
                    try:
                        urllib.request.urlopen(f'http://127.0.0.1:{port}/actuator/health',timeout=2).close();break
                    except Exception:
                        if time.monotonic()>deadline:raise AssertionError('Container startup timeout')
                        time.sleep(.2)
            if DIAGNOSTIC:
                log=(h.EVIDENCE/'broker-probe.log').open('w')
                probe=subprocess.Popen([str(Path(os.environ['JAVA_HOME'])/'bin/java'),'-Xmx128m','tools/BrokerProbe.java',
                    'service:jmx:rmi:///jndi/rmi://127.0.0.1:39999/jmxrmi',str(h.EVIDENCE/'broker-series.jsonl'),'500'],
                    cwd=h.ROOT,stdout=log,stderr=subprocess.STDOUT)
                h.PROCESSES['broker_probe']=probe;log.close()
                deadline=time.monotonic()+30
                while 'READY' not in (h.EVIDENCE/'broker-probe.log').read_text():
                    if probe.poll() is not None or time.monotonic()>deadline:raise AssertionError('Broker probe failed; see private evidence')
                    time.sleep(.1)
        else:
            for role in ['api','prepare','sink']:h.start(role,**settings)
        for rate in map(int,args.rates.split(',')):
            for mode in args.modes.split(','):
                for repeat in range(args.repeat):
                    result=stage(f'{mode}-{rate}-{repeat+1}',rate,args.seconds,mode,args.poll,args.echo,args.warm)
                    results.append(result)
                    (h.EVIDENCE/'results.json').write_text(json.dumps(results,indent=2)+'\n')
            if not args.echo and any(not r.get('stable',False) for r in results if int(r['rate'])==rate and r['observer_mode']!='off'):
                print('Stopped load escalation after incomplete/unstable target',flush=True);break
    finally:
        if RUNTIME=='docker':
            subprocess.run(compose('stop','api','prepare','sink'),cwd=h.ROOT,env=RUNTIME_ENV,stdout=subprocess.DEVNULL)
            if DIAGNOSTIC:
                probe=h.PROCESSES.get('broker_probe')
                early_exit=probe.poll() if probe is not None else None
                h.stop('broker_probe')
                series=h.EVIDENCE/'broker-series.jsonl'
                sample_count=sum(1 for line in series.open()) if series.exists() else 0
                diagnostic_status={'profile':'JMX+API-scrapes+JFR+pressure','interval_ms':500,
                                   'probe_ready':probe is not None and early_exit is None and sample_count>0,
                                   'probe_exit_before_cleanup':early_exit,'broker_samples':sample_count,'recordings':{}}
                subprocess.run(compose('stop','kafka'),cwd=h.ROOT,env=RUNTIME_ENV,stdout=subprocess.DEVNULL)
                for role in ['api','broker']:
                    container='kafka' if role=='broker' else role
                    target=h.EVIDENCE/f'{role}.jfr'
                    copied=subprocess.run(['docker','cp',f'event-throughput-lab-{container}-1:/tmp/lab-{role}.jfr',str(target)],capture_output=True)
                    if copied.returncode==0:target.chmod(0o600)
                    diagnostic_status['recordings'][role]=copied.returncode==0 and target.stat().st_size>0
                # Remove diagnostic JMX/JFR from our broker; preserve data and all other projects.
                DIAGNOSTIC=False
                subprocess.run(compose('up','-d','kafka'),cwd=h.ROOT,env=RUNTIME_ENV,stdout=subprocess.DEVNULL,check=True)
                diagnostic_status['broker_restored']=True
                (h.EVIDENCE/'diagnostics.json').write_text(json.dumps(diagnostic_status,indent=2))
        for key in list(h.PROCESSES):h.stop(key)
        (h.EVIDENCE/'results.json').write_text(json.dumps(results,indent=2)+'\n')
        print('Evidence: '+str(h.EVIDENCE),flush=True)

if __name__=='__main__':main()
