"""Show that BACKWARD and FORWARD are not interchangeable."""
from io import BytesIO
import json,uuid,urllib.request
from fastavro import schemaless_reader,schemaless_writer
from fastavro._read_common import SchemaResolutionError
base="http://127.0.0.1:18081"
subject="m08-rollout-"+uuid.uuid4().hex[:8]+"-value"
def request(path,method,body):
    q=urllib.request.Request(base+path,data=json.dumps(body).encode(),method=method,headers={"Content-Type":"application/vnd.schemaregistry.v1+json"})
    with urllib.request.urlopen(q,timeout=10) as r:return json.load(r)
def schema(fields):return {"type":"record","name":"Order","fields":fields}
ident={"name":"order_id","type":"string"}
currency={"name":"currency","type":"string"}
v1=schema([ident,currency])
v2=schema([ident])
def envelope(x):return {"schemaType":"AVRO","schema":json.dumps(x)}
def decode(w,r,record):
    b=BytesIO();schemaless_writer(b,w,record);b.seek(0);return schemaless_reader(b,w,r)
print("CHANGE | v1 requires currency with no default | v2 removes currency")
request("/config/"+subject,"PUT",{"compatibility":"BACKWARD"})
request("/subjects/"+subject+"/versions","POST",envelope(v1))
def compatible(mode):
    request("/config/"+subject,"PUT",{"compatibility":mode})
    return request("/compatibility/subjects/"+subject+"/versions/latest","POST",envelope(v2))["is_compatible"]
assert compatible("BACKWARD") is True
print("REGISTRY CHECK | BACKWARD=true | new reader reads older data")
assert compatible("FORWARD") is False
print("REGISTRY CHECK | FORWARD=false | old reader requires the removed field")
ok=decode(v1,v2,{"order_id":"A104","currency":"CAD"})
assert ok=={"order_id":"A104"}
print(f"OLD WRITER -> NEW READER | success | {ok}")
try:decode(v2,v1,{"order_id":"A104"})
except SchemaResolutionError:
    print("NEW WRITER -> OLD READER | blocked | old reader has no currency default")
else:raise AssertionError("The old reader should not resolve new bytes")
print("PASS | one-way rollout compatibility verified in Registry and with actual Avro bytes")
