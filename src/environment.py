import json,subprocess,urllib.request,importlib.metadata
from common import *
def get(url,path):
 try:
  with urllib.request.urlopen(url+'/api/'+path,timeout=10) as f:return json.load(f)
 except OSError:return {'status':'not running'}
r={'python':subprocess.check_output([__import__('sys').executable,'--version'],text=True).strip(),'model':MODEL,'model_options':{'num_gpu':99,'num_thread':8,'num_ctx':8192,'temperature':0,'seed':42,'num_predict':64},'packages':{x:importlib.metadata.version(x) for x in ['pyiceberg','pyarrow','confluent-kafka','jsonschema']},'kafka_image':'apache/kafka:4.1.1','ollama_cpu_image':'ollama/ollama:0.13.5','source_catalog':'lab_s3','rustfs_endpoint':os.getenv('S3_ENDPOINT','http://127.0.0.1:19006'),'ollama_cpu_version':get('http://127.0.0.1:11435','version'),'ollama_native_version':get('http://127.0.0.1:11434','version'),'ollama_tags':get('http://127.0.0.1:11434','tags'),'ollama_gpu':get('http://127.0.0.1:11434','ps')}
save('environment.json',r);emit('environment',**r)
