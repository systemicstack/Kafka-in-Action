"""Local-only authentication and ACL fixture. All credentials are disposable lab values."""
from __future__ import annotations
import argparse, json, subprocess, time, uuid
from pathlib import Path
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, AclBinding, AclOperation, AclPermissionType, NewTopic, ResourcePatternType, ResourceType

HERE=Path(__file__).resolve().parent
RUNTIME=HERE/'.tls-runtime'
PASSWORD='lab-keystore-only'
IDENTITIES={'workbench-admin':'disposable-admin','orders-reader':'disposable-reader','orders-writer':'disposable-writer'}
def run(args):
 subprocess.run(args,check=True,capture_output=True,text=True)
def config(name):
 return {'bootstrap.servers':'127.0.0.1:19417','security.protocol':'SASL_SSL',
 'ssl.ca.location':str(RUNTIME/'server.pem'),'ssl.endpoint.identification.algorithm':'https',
 'sasl.mechanism':'PLAIN','sasl.username':name,'sasl.password':IDENTITIES[name],
 'socket.timeout.ms':5000,'log_level':0}
def setup():
 RUNTIME.mkdir(mode=0o700,exist_ok=True)
 ks=RUNTIME/'kafka.p12'
 if not ks.exists():
  run(['keytool','-genkeypair','-alias','broker','-dname','CN=localhost','-ext','SAN=dns:localhost,ip:127.0.0.1',
       '-validity','30','-keyalg','RSA','-keysize','2048','-storetype','PKCS12','-keystore',str(ks),'-storepass',PASSWORD,'-keypass',PASSWORD])
  run(['keytool','-exportcert','-rfc','-alias','broker','-keystore',str(ks),'-storepass',PASSWORD,'-file',str(RUNTIME/'server.pem')])
  # Docker Desktop maps this local file into its VM under the broker container user.
  # Only this generated disposable private key is readable inside that container.
  ks.chmod(0o644)
 # JAAS option names are taken literally by the PLAIN implementation.
 users=' '.join('user_'+k+'="'+v+'"' for k,v in IDENTITIES.items())
 jaas='org.apache.kafka.common.security.plain.PlainLoginModule required '+users+';'
 cfg={'name':'kafka-17-secure-review','services':{'broker':{'image':'apache/kafka:4.2.0',
  'ports':['127.0.0.1:19417:9094'],'volumes':[str(ks)+':/run/lesson/kafka.p12:ro'],
  'environment':{
   'CLUSTER_ID':'Kaf17TransportPolicyQ','KAFKA_NODE_ID':'1','KAFKA_PROCESS_ROLES':'controller,broker',
   'KAFKA_LISTENERS':'INTERNAL://0.0.0.0:29092,CONTROLLER://0.0.0.0:9093,EXTERNAL://0.0.0.0:9094',
   'KAFKA_ADVERTISED_LISTENERS':'INTERNAL://broker:29092,EXTERNAL://127.0.0.1:19417',
   'KAFKA_CONTROLLER_QUORUM_VOTERS':'1@localhost:9093','KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER','KAFKA_INTER_BROKER_LISTENER_NAME':'INTERNAL',
   'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:SASL_SSL',
   'KAFKA_SASL_ENABLED_MECHANISMS':'PLAIN','KAFKA_LISTENER_NAME_EXTERNAL_SASL_ENABLED_MECHANISMS':'PLAIN',
   'KAFKA_LISTENER_NAME_EXTERNAL_PLAIN_SASL_JAAS_CONFIG':jaas,'KAFKA_SSL_KEYSTORE_LOCATION':'/run/lesson/kafka.p12',
   'KAFKA_SSL_KEYSTORE_TYPE':'PKCS12','KAFKA_SSL_KEYSTORE_PASSWORD':PASSWORD,'KAFKA_SSL_KEY_PASSWORD':PASSWORD,
   'KAFKA_SSL_CLIENT_AUTH':'none','KAFKA_AUTHORIZER_CLASS_NAME':'org.apache.kafka.metadata.authorizer.StandardAuthorizer',
   'KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND':'false','KAFKA_SUPER_USERS':'User:ANONYMOUS;User:workbench-admin',
   'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':'1','KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':'1',
   'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':'1','KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':'0','KAFKA_HEAP_OPTS':'-Xmx300m',
   'KAFKA_AUTO_CREATE_TOPICS_ENABLE':'false','KAFKA_LOG_DIRS':'/tmp/kafka-security-records'}}}}
 f=RUNTIME/'compose.json';f.write_text(json.dumps(cfg,indent=2)+'\n');f.chmod(0o600)
 run(['docker','compose','-f',str(f),'up','-d'])
 admin=AdminClient(config('workbench-admin'))
 end=time.monotonic()+50
 while time.monotonic()<end:
  try:
   if admin.list_topics(timeout=3).brokers:break
  except Exception:pass
 else:raise RuntimeError('Local SASL/TLS broker did not become ready')
def say(a,b):print(f'{a} | {b}',flush=True)
def permissions():
 token=uuid.uuid4().hex[:7];topic=f'lesson-orders-{token}';group=f'lesson-reader-{token}'
 admin=AdminClient(config('workbench-admin'))
 admin.create_topics([NewTopic(topic,1,1)])[topic].result(9)
 rules=[(ResourceType.TOPIC,topic,'orders-reader',AclOperation.READ),(ResourceType.GROUP,group,'orders-reader',AclOperation.READ),
        (ResourceType.TOPIC,topic,'orders-writer',AclOperation.WRITE)]
 for f in admin.create_acls([AclBinding(rt,name,ResourcePatternType.LITERAL,'User:'+user,'*',op,AclPermissionType.ALLOW) for rt,name,user,op in rules]).values():
  f.result(8)
 say('SCOPED POLICY','reader can read Orders and its group; writer can publish to Orders')
 def send(name,marker):
  p=Producer({**config(name),'message.timeout.ms':6500,'enable.idempotence':False,'acks':'all'})
  got=[];p.produce(topic,key=marker,value=marker,on_delivery=lambda e,m:got.append((e,m)));p.flush(8)
  assert len(got)==1
  return got[0]
 err,m=send('orders-writer','A104')
 assert err is None,err
 say('WRITER PUBLISH',f'A104 acknowledged at offset {m.offset()}')
 reader=Consumer({**config('orders-reader'),'group.id':group,'auto.offset.reset':'earliest','enable.auto.commit':False})
 try:
  reader.subscribe([topic]);end=time.monotonic()+15
  while time.monotonic()<end:
   msg=reader.poll(1)
   if msg and not msg.error():
    assert msg.value()==b'A104'
    say('READER READ','A104 received by the permitted consumer group'); break
  else:raise RuntimeError('No authorized read')
 finally:reader.close()
 denied,_=send('orders-reader','B205')
 assert denied and 'AUTHORIZATION' in denied.name(),denied
 say('READER PUBLISH',denied.name()+'; no success acknowledgment')
 say('PASS','same listener and topic; application identity and requested operation differ')
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('scenario',choices=['setup','permissions']);a=p.parse_args()
 {'setup':setup,'permissions':permissions}[a.scenario]()
