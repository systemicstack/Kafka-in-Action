"""Rotate a disposable SCRAM test credential without modifying the role's ACL."""
from pathlib import Path
import json, secrets, subprocess, time, uuid
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import (AdminClient,AclBinding,AclOperation,AclPermissionType,NewTopic,ResourcePatternType,
 ResourceType,ScramCredentialInfo,ScramMechanism,UserScramCredentialUpsertion)
from security_fixture import RUNTIME,config,say

def main():
 base=json.loads((RUNTIME/'compose.json').read_text())
 base['name']='kafka-17-rotation-only'
 service=base['services']['broker']
 service['ports']=['127.0.0.1:19418:9094']
 env=service['environment']
 env.update(KAFKA_ADVERTISED_LISTENERS='INTERNAL://broker:29092,EXTERNAL://127.0.0.1:19418',
            KAFKA_SASL_ENABLED_MECHANISMS='PLAIN,SCRAM-SHA-256',
            KAFKA_LISTENER_NAME_EXTERNAL_SASL_ENABLED_MECHANISMS='PLAIN,SCRAM-SHA-256',
            KAFKA_LISTENER_NAME_EXTERNAL_SCRAM___SHA___256_SASL_JAAS_CONFIG='org.apache.kafka.common.security.scram.ScramLoginModule required;')
 f=RUNTIME/'rotation-compose.json';f.write_text(json.dumps(base));f.chmod(0o600)
 boot='127.0.0.1:19418'
 subprocess.run(['docker','compose','-f',str(f),'up','-d'],check=True,capture_output=True,text=True)
 admin=AdminClient({**config('workbench-admin'),'bootstrap.servers':boot})
 user='orders-rotate-'+uuid.uuid4().hex[:6]
 topic='orders-'+uuid.uuid4().hex[:6]
 group='reader-'+uuid.uuid4().hex[:6]
 old,new=secrets.token_urlsafe(24),secrets.token_urlsafe(24)
 for _ in range(15):
  try:
   if admin.list_topics(timeout=3).brokers:break
  except Exception:time.sleep(.48)
 else:raise RuntimeError('Rotation broker did not become ready')
 admin.create_topics([NewTopic(topic,1,1)])[topic].result(10)
 role=[(ResourceType.TOPIC,topic,AclOperation.READ),(ResourceType.GROUP,group,AclOperation.READ)]
 for future in admin.create_acls([AclBinding(resource,name,ResourcePatternType.LITERAL,'User:'+user,'*',op,AclPermissionType.ALLOW) for resource,name,op in role]).values():future.result(8)
 def credential(value):
  info=ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256,4096)
  fs=admin.alter_user_scram_credentials([UserScramCredentialUpsertion(user,info,value.encode())])
  fs[user].result(10)
 def cfg(value):
  return {**config('orders-reader'),'bootstrap.servers':boot,'sasl.username':user,
          'sasl.mechanism':'SCRAM-SHA-256','sasl.password':value}
 def auth(value):
  return AdminClient(cfg(value)).list_topics(timeout=7)
 credential(old);auth(old);say('ORIGINAL CREDENTIAL','fresh client authenticated with the test reader role')
 credential(new);auth(new);say('REPLACEMENT CREDENTIAL','fresh client authenticated as the same principal')
 errors=[]
 rejected=Consumer({**cfg(old),'group.id':group,'error_cb':lambda err:errors.append(err)})
 try:
  until=time.monotonic()+9
  while time.monotonic()<until and not any('AUTHENTICATION' in e.name() for e in errors):rejected.poll(.3)
  assert any('AUTHENTICATION' in e.name() for e in errors)
  say('OLD CREDENTIAL REJECTED','authentication failed on a fresh session after rotation')
 finally:rejected.close()
 writer=Producer({**config('workbench-admin'),'bootstrap.servers':boot,'message.timeout.ms':4500})
 writer.produce(topic,key='A104',value='A104');assert writer.flush(8)==0
 reader=Consumer({**cfg(new),'group.id':group,'auto.offset.reset':'earliest','enable.auto.commit':False})
 try:
  reader.subscribe([topic]);until=time.monotonic()+14
  while time.monotonic()<until:
   msg=reader.poll(.8)
   if msg and not msg.error():assert msg.value()==b'A104';break
  else:raise RuntimeError('Replacement test reader did not read the known record')
  say('READ STILL ALLOWED','fresh SCRAM session received A104')
 finally:reader.close()
 blocked=[]
 reader_write=Producer({**cfg(new),'message.timeout.ms':5500,'enable.idempotence':False})
 reader_write.produce(topic,key='B205',value='B205',on_delivery=lambda err,_:blocked.append(err))
 reader_write.flush(8)
 assert blocked and blocked[0] and 'AUTHORIZATION' in blocked[0].name()
 say('WRITE STILL DENIED',blocked[0].name())
 say('PASS','same principal and ACL scope; fresh session verification only')
if __name__=='__main__':main()
