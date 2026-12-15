"""Read final Iceberg table in a fresh process, compare exact ID sets, export CSV."""
import csv,json,collections
from jsonschema import validate
from common import *
def main():
 selected=[json.loads(x) for x in (ROOT/'data/selected_vacancies.jsonl').read_text().splitlines()]
 table=catalog().load_table(TABLE);rows=table.scan().to_arrow().to_pylist();rows.sort(key=lambda r:r['vacancy_id'])
 expected={int(r['vacancy_id']) for r in selected};counts=collections.Counter(r['vacancy_id'] for r in rows)
 missing=sorted(expected-set(counts));extra=sorted(set(counts)-expected);duplicates={k:v for k,v in counts.items() if v>1}
 for row in rows:
  validate(row,schema('answers'));dt.datetime.fromisoformat(row['answered_at'])
 assert len(rows)==len(expected)==150 and not missing and not extra and not duplicates
 assert list(rows[0])==list(schema('answers')['properties'])
 with (ROOT/'results/answers.csv').open('w',newline='',encoding='utf-8') as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
 before=[];after=[]
 for name,target in [('decision.log',before),('decision-restarted.log',after)]:
  for line in (ROOT/'logs'/name).read_text().splitlines():
   try:r=json.loads(line)
   except ValueError:continue
   if r.get('event')=='answered':target.append(r)
 assert len(before)+len(after)==150
 assert sorted(r['input_offset'] for r in before+after)==list(range(150))
 restart=json.loads((ROOT/'results/restart_test.json').read_text());restart.update({'last_committed_before_stop':before[-1]['input_offset']+1,'first_committed_after_restart':after[0]['input_offset'],'continued_from_committed_position':after[0]['input_offset']==before[-1]['input_offset']+1,'completed_before_stop':len(before),'completed_after_restart':len(after)})
 assert restart['continued_from_committed_position'] and restart['pause_seconds']>=120
 save('restart_test.json',restart)
 result={'table':TABLE,'catalog':'lab_s3 (ДЗ №6)','snapshot_id':table.current_snapshot().snapshot_id,'rows':len(rows),'unique_vacancy_ids':len(counts),'missing':missing,'extra':extra,'duplicate_ids':duplicates,'valid_schema':True,'export_columns':list(rows[0]),'grade_counts':dict(collections.Counter(r['grade'] for r in rows)),'work_format_counts':dict(collections.Counter(r['work_format'] for r in rows)),'restart_verified':True}
 metrics=json.loads((ROOT/'results/metrics.json').read_text());run=json.loads((ROOT/'results/run_summary.json').read_text())
 if not metrics or metrics[-1]['persisted']!=150:
  metrics.append({'at':now(),'epoch':run['ended_epoch'],'elapsed_seconds':run['elapsed_seconds'],'persisted':150,'sent_minus_persisted':0,'kafka_group_describe':(ROOT/'logs/lag-final.txt').read_text()});save('metrics.json',metrics)
 save('integrity.json',result);emit('verified',**result)
 save('table_history.json',table.inspect.snapshots().to_pylist())
if __name__=='__main__':main()
