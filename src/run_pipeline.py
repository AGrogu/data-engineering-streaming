"""One actual run: monitor lag, SIGKILL decision after 75 completions, wait 120 s, restart."""
import subprocess,sys,time,json,os
from common import *
PYTHON=sys.executable
container='hw7-streaming-kafka-1'
def cli(tool,*args):
 return subprocess.run(['docker','exec',container,'/opt/kafka/bin/'+tool,'--bootstrap-server','localhost:9092',*args],capture_output=True,text=True,timeout=60)
def group_snapshot(stage):
 try:
  r=cli('kafka-consumer-groups.sh','--describe','--group',GROUP);text=r.stdout+r.stderr
 except subprocess.TimeoutExpired:
  text='METRIC_TIMEOUT: group describe exceeded 60 seconds; processing continues\n'
 (ROOT/'logs'/f'lag-{stage}.txt').write_text(text)
 return text

def start(service,label=None):
 f=(ROOT/'logs'/((label or service)+'.log')).open('a')
 return subprocess.Popen([PYTHON,'-u',str(ROOT/'src'/f'{service}.py')],stdout=f,stderr=subprocess.STDOUT)
def main():
 assert (ROOT/'results/experiment_summary.json').exists(),'Run experiment first'
 resume='--resume' in sys.argv
 if not resume:
  for topic in ['vacancies','answers']:
   r=cli('kafka-topics.sh','--create','--topic',topic,'--partitions','1','--replication-factor','1')
   assert r.returncode==0,r.stderr+r.stdout
  (ROOT/'logs/topics.txt').write_text(cli('kafka-topics.sh','--describe').stdout)
  assert not catalog().table_exists(TABLE),'Table exists: preserve run'
 previous_stop=json.loads((ROOT/'results/restart_test.json').read_text()) if resume and (ROOT/'results/restart_test.json').exists() else None
 if previous_stop:
  while time.time()-previous_stop['epoch']<120:time.sleep(.2)
  group_snapshot('before-restart')
 sink=start('sink');decision=start('decision','decision-restarted' if previous_stop else None);time.sleep(4)
 if not resume:
  prod=start('producer');assert prod.wait(timeout=90)==0
 start_epoch=json.loads((ROOT/'results/producer.json').read_text())['start_epoch']
 stop=previous_stop;restart_at=time.time() if previous_stop else None
 if previous_stop:
  stop.update({'restarted_at':now(),'restart_epoch':restart_at,'pause_seconds':restart_at-stop['epoch']});save('restart_test.json',stop);emit('restarted',pause=stop['pause_seconds'])
 metrics=json.loads((ROOT/'results/metrics.json').read_text()) if resume else [];last=0
 try:
  while True:
   text=(ROOT/'logs/decision.log').read_text();n=sum('"event": "answered"' in x for x in text.splitlines())
   persisted=(ROOT/'logs/sink.log').read_text();written=sum('"event": "persisted"' in x for x in persisted.splitlines())
   if stop is None and n>=75:
    before=group_snapshot('before-stop');decision.kill();decision.wait(timeout=20)
    stop={'at':now(),'epoch':time.time(),'answered':n,'persisted':written,'before':before}
    group_snapshot('stopped');save('restart_test.json',stop);emit('stopped',answered=n,written=written)
   if stop and restart_at is None and time.time()-stop['epoch']>=120:
    group_snapshot('before-restart');decision=start('decision','decision-restarted');restart_at=time.time()
    stop.update({'restarted_at':now(),'restart_epoch':restart_at,'pause_seconds':restart_at-stop['epoch']});save('restart_test.json',stop);emit('restarted',pause=stop['pause_seconds'])
   if time.time()-last>=10:
    stage=str(len(metrics));lag=group_snapshot(stage)
    item={'at':now(),'epoch':time.time(),'elapsed_seconds':time.time()-start_epoch,'persisted':written,'sent_minus_persisted':150-written,'kafka_group_describe':lag}
    metrics.append(item);save('metrics.json',metrics);emit('progress',written=written,remaining=150-written);last=time.time()
   if written>=150:break
   if sink.poll() is not None:raise RuntimeError('Sink stopped early')
   if decision.poll() is not None and (stop is None or restart_at is not None):raise RuntimeError('Decision stopped unexpectedly')
   if time.time()-start_epoch>28800:raise TimeoutError('Pipeline timeout')
   time.sleep(.2)
  sink.wait(timeout=30);group_snapshot('final')
  elapsed=time.time()-start_epoch
  save('run_summary.json',{'sent':150,'persisted':150,'elapsed_seconds':elapsed,'pause_seconds':stop['pause_seconds'],'rate_per_minute_including_pause':150*60/elapsed,'rate_per_minute_excluding_pause':150*60/(elapsed-stop['pause_seconds']),'started_epoch':start_epoch,'ended_epoch':time.time()})
 finally:
  for p in [decision,sink]:
   if p.poll() is None:p.terminate()
if __name__=='__main__':main()
