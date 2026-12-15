"""Kafka transaction atomically publishes answer and commits input offset."""
import json,time
from confluent_kafka import Consumer,Producer,TopicPartition
from jsonschema import validate
from common import *
from model import ask,clean,format_answer

def main():
 c=Consumer({'bootstrap.servers':BOOTSTRAP,'group.id':GROUP,'auto.offset.reset':'earliest','enable.auto.commit':False,'isolation.level':'read_committed','max.poll.interval.ms':1800000})
 p=Producer({'bootstrap.servers':BOOTSTRAP,'transactional.id':'hw7-decision-transaction-v1','transaction.timeout.ms':120000})
 p.init_transactions(60);c.subscribe(['vacancies'])
 chunked=json.loads((ROOT/'results/experiment_summary.json').read_text())['use_chunks']
 emit('decision_started',group=GROUP,chunked=chunked)
 try:
  while True:
   m=c.poll(1)
   if m is None:continue
   if m.error():raise RuntimeError(m.error())
   row=json.loads(m.value());validate(row,schema('vacancies'));start=time.monotonic()
   emit('processing',vacancy_id=row['vacancy_id'],input_offset=m.offset())
   text=clean(row['description']);grade,tg=ask(row['name'],text,'grade')
   form,tf,answers=format_answer(row['name'],text,chunked)
   result={'vacancy_id':row['vacancy_id'],'grade':grade,'work_format':form,'model':MODEL,'answered_at':now()}
   validate(result,schema('answers'))
   p.begin_transaction()
   try:
    p.produce('answers',key=str(row['vacancy_id']),value=json.dumps(result,ensure_ascii=False));p.flush(30)
    p.send_offsets_to_transaction([TopicPartition(m.topic(),m.partition(),m.offset()+1)],c.consumer_group_metadata())
    p.commit_transaction(60)
   except BaseException:
    p.abort_transaction(60);raise
   emit('answered',vacancy_id=row['vacancy_id'],input_offset=m.offset(),seconds=time.monotonic()-start,**{k:result[k] for k in ['grade','work_format']})
 finally:c.close()
if __name__=='__main__':main()
