"""Strict ordering, exact-description deduplication BEFORE limit."""
import json,hashlib
from common import *
def main():
 table=catalog(os.getenv('SOURCE_MODE','s3')).load_table('lab.silver')
 rows=table.scan().to_arrow().to_pylist()
 rows.sort(key=lambda r:(r.get('published_at') or r['published_date'],int(r['vacancy_id'])),reverse=True)
 seen=set();selected=[]
 for r in rows:
  description=r['description']
  if description in seen:continue
  seen.add(description);selected.append(r)
  if len(selected)==150:break
 assert len(selected)==150
 assert len({int(r['vacancy_id']) for r in selected})==150
 path=ROOT/'data/selected_vacancies.jsonl'
 path.write_text(''.join(json.dumps({k:r[k] for k in ['vacancy_id','name','description','published_at']},ensure_ascii=False,default=str)+'\n' for r in selected))
 result={'source_table':'lab.silver','source_rows':len(rows),'snapshot_id':table.current_snapshot().snapshot_id,'selected':len(selected),'unique_descriptions':len({r['description'] for r in selected}),'unique_ids':150,'order':'published_at DESC, numeric vacancy_id DESC; exact description first; LIMIT 150','selection_sha256':hashlib.sha256(path.read_bytes()).hexdigest()}
 save('selection.json',result);emit('selection',**result)
if __name__=='__main__':main()
