"""Shared configuration. Credentials are loaded from a private file, never exported."""
import os,json,datetime as dt
from pathlib import Path
from pyiceberg.catalog import load_catalog
from pyiceberg.io.pyarrow import PyArrowFileIO
ROOT=Path(__file__).resolve().parents[1]
STATE=Path(os.environ['LAB6_STATE']).resolve()
MODEL=os.getenv('MODEL','qwen2.5:3b')
BOOTSTRAP=os.getenv('KAFKA_BOOTSTRAP','127.0.0.1:19092')
GROUP='hw7-decision-v1'
TABLE='lab.streaming_answers'
def now():return dt.datetime.now(dt.timezone.utc).isoformat()
def save(name,value):
 (ROOT/'results'/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str)+'\n')
def emit(event,**kw):print(json.dumps({'at':now(),'event':event,**kw},ensure_ascii=False,default=str),flush=True)
class MappedIO(PyArrowFileIO):
 """Read preserved lab6 local file locations after the Docker mount is removed."""
 def new_input(self,location):
  if location.startswith('file:///state/'):location='file://'+str(STATE/location.removeprefix('file:///state/'))
  return super().new_input(location)
def catalog(mode='s3'):
 props={'type':'sql','uri':'sqlite:///'+str(STATE/f'{mode}-catalog.sqlite'),'warehouse':'s3://iceberg-homework/warehouse' if mode=='s3' else 'file://'+str(STATE/'local-warehouse')}
 if mode=='local':props['py-io-impl']='common.MappedIO'
 else:
  env={}
  for line in (STATE/'.env').read_text().splitlines():
   if '=' in line:
    k,v=line.split('=',1);env[k]=v
  props.update({'s3.endpoint':os.getenv('S3_ENDPOINT','http://127.0.0.1:19006'),'s3.access-key-id':env['RUSTFS_ACCESS_KEY'],'s3.secret-access-key':env['RUSTFS_SECRET_KEY'],'s3.region':'us-east-1','s3.force-virtual-addressing':'false'})
 return load_catalog('lab_'+mode,**props)
def schema(name):return json.loads((ROOT/'schemas'/f'{name}.json').read_text())
