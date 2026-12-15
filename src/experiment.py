import json,time
from common import *
from model import *
rows=[json.loads(line) for line in (ROOT/'data/selected_vacancies.jsonl').read_text().splitlines()]
rows.sort(key=lambda r:(len(r['description']),int(r['vacancy_id'])),reverse=True)
# Warm-up excluded from measured experiment; identical prompt and deterministic options.
ask('Python разработчик','Работа в офисе.','work_format')
results=[]
for row in rows[:20]:
 text=clean(row['description'])
 whole,tw,_=format_answer(row['name'],text)
 chunked,tc,answers=format_answer(row['name'],text,True)
 item={'vacancy_id':int(row['vacancy_id']),'raw_length':len(row['description']),'clean_length':len(text),'whole':whole,'chunked':chunked,'chunk_answers':answers,'whole_seconds':tw,'chunk_seconds':tc,'time_ratio':tc/tw,'changed':whole!=chunked}
 results.append(item);save('long_text_experiment.json',results);emit('experiment_item',**item)
summary={'n':len(results),'changed':sum(x['changed'] for x in results),'whole_seconds':sum(x['whole_seconds'] for x in results),'chunk_seconds':sum(x['chunk_seconds'] for x in results)}
summary['time_ratio']=summary['chunk_seconds']/summary['whole_seconds']
# Preserve local evidence found in any chunk rather than discard it in the long prompt.
summary['use_chunks']=summary['changed']>0
summary['decision']='Использовать чанки: есть изменения ответов, сохраняем явно найденный формат из частей.' if summary['use_chunks'] else 'Использовать полный текст: ответы совпали во всех 20 случаях; дополнительные вызовы не дали изменений.'
save('experiment_summary.json',summary);emit('experiment_complete',**summary)
