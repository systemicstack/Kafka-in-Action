#!/usr/bin/env python3
"""Real Confluent Schema Registry compatibility checks and local Avro decoding."""
from io import BytesIO
import json
import urllib.error
import urllib.request
import uuid
from fastavro import schemaless_reader,schemaless_writer

root="http://127.0.0.1:18081"
tag="m08-"+uuid.uuid4().hex[:10]
def api(path, verb="GET", data=None, expected=(200,)):
    r=urllib.request.Request(root+path,data=json.dumps(data).encode() if data is not None else None,method=verb,
        headers={"Content-Type":"application/vnd.schemaregistry.v1+json"})
    try:
        with urllib.request.urlopen(r,timeout=8) as f: status,body=f.status,f.read()
    except urllib.error.HTTPError as e:status,body=e.code,e.read()
    b=json.loads(body)
    if status not in expected:raise RuntimeError((status,b))
    return status,b
def field(name,t,default=...):
    v={"name":name,"type":t}
    if default is not ...:v["default"]=default
    return v
def schema(*f): return {"type":"record","name":"CheckoutOrder","namespace":"systemic.kafka.m08","fields":list(f)}
order=field("order_id","string")
currency=field("currency","string")
old=schema(order,currency)
add=schema(order,currency,field("region","string","UNKNOWN"))
bad=schema(order,field("currency","int"))
def payload(s): return {"schema":json.dumps(s,sort_keys=True),"schemaType":"AVRO"}
def put_mode(sub,mode): return api("/config/"+sub,"PUT",{"compatibility":mode})
def register(sub,s,expected=(200,)):return api(f"/subjects/{sub}/versions","POST",payload(s),expected)
sub=tag+"-add-value"
put_mode(sub,"BACKWARD")
_,first=register(sub,old)
_,second=register(sub,add)
status,rejected=register(sub,bad,(409,))
assert status==409 and first["id"]!=second["id"]
f=BytesIO()
schemaless_writer(f,old,{"order_id":"A104","currency":"CAD"})
f.seek(0)
decoded=schemaless_reader(f,old,add)
assert decoded["region"]=="UNKNOWN"
print(f"ADDITIVE CHANGE | schema ids {first['id']} then {second['id']} | decoded={decoded}")
print(f"REJECTED TYPE CHANGE | http={status} | error_code={rejected['error_code']}")
sub=tag+"-history-value"
put_mode(sub,"BACKWARD")
register(sub,old)
register(sub,schema(order))
candidate=schema(order,field("currency","int",0))
path=f"/compatibility/subjects/{sub}/versions"
_,latest=api(path+"/latest","POST",payload(candidate))
put_mode(sub,"BACKWARD_TRANSITIVE")
_,all_versions=api(path,"POST",payload(candidate))
assert latest["is_compatible"] is True and all_versions["is_compatible"] is False
print(f"CHECK HISTORY | latest-only={latest['is_compatible']} | transitive={all_versions['is_compatible']}")
print("PASS | registry acceptance, rejection, and Avro reader default verified")
