"""Single writer, persistent idempotency by ID in Iceberg, commit offset after append."""
import json,time
import pyarrow as pa
from confluent_kafka import Consumer
from jsonschema import validate
from common import *
ARROW=pa.schema([pa.field('vacancy_id',pa.int64(),nullable=False),*[pa.field(x,pa.string(),nullable=False) for x in ['grade','work_format','model','answered_at']]])
def main():
 cat=catalog();table=cat.create_table_if_not_exists(TABLE,schema=ARROW)
 seen={r['vacancy_id'] for r in table.scan(selected_fields=('vacancy_id',)).to_arrow().to_pylist()}
 c=Consumer({'bootstrap.servers':BOOTSTRAP,'group.id':'hw7-iceberg-sink-v1','auto.offset.reset':'earliest','enable.auto.commit':False,'isolation.level':'read_committed'})
 c.subscribe(['answers']);emit('sink_started',already_written=len(seen))
 try:
  while True:
   m=c.poll(1)
   if m is None:continue
   if m.error():raise RuntimeError(m.error())
   row=json.loads(m.value());validate(row,schema('answers'))
   if row['vacancy_id'] not in seen:
    table.append(pa.Table.from_pylist([row],schema=ARROW));seen.add(row['vacancy_id'])
    emit('persisted',vacancy_id=row['vacancy_id'],total=len(seen),answer_offset=m.offset(),snapshot=table.current_snapshot().snapshot_id)
   else:emit('duplicate_skipped',vacancy_id=row['vacancy_id'])
   c.commit(message=m,asynchronous=False)
   if len(seen)==150:break
 finally:c.close()
if __name__=='__main__':main()
