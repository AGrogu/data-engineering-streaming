import json,time
from confluent_kafka import Producer
from jsonschema import validate
from common import *
def main():
 p=Producer({'bootstrap.servers':BOOTSTRAP,'enable.idempotence':True,'acks':'all'})
 rows=[json.loads(x) for x in (ROOT/'data/selected_vacancies.jsonl').read_text().splitlines()]
 errors=[];start=time.time()
 def delivered(err,msg):
  if err:errors.append(str(err))
  else:emit('sent',offset=msg.offset(),partition=msg.partition())
 for row in rows:
  msg={'vacancy_id':int(row['vacancy_id']),'name':row['name'],'description':row['description'],'sent_at':now()}
  validate(msg,schema('vacancies'))
  p.produce('vacancies',key=str(msg['vacancy_id']),value=json.dumps(msg,ensure_ascii=False),on_delivery=delivered);p.poll(0)
 assert p.flush(60)==0 and not errors,errors
 save('producer.json',{'sent':len(rows),'start_epoch':start,'end_epoch':time.time()});emit('producer_complete',sent=len(rows))
if __name__=='__main__':main()
