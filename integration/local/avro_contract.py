"""Encode the local fixture, or read its transported Avro bytes."""
import base64, io, json, sys
from pathlib import Path
from avro import io as a, schema
root = Path(__file__).parent
def load(name):
    return schema.parse((root / ('warehouse_' + name + '.avsc')).read_text())
writer = load('v1')
if sys.argv[1] == 'write':
    payload = {'reading_id':'CR-610','room':'F3','temp_c':-17.5}
    buf = io.BytesIO()
    a.DatumWriter(writer).write(payload, a.BinaryEncoder(buf))
    print(base64.b64encode(buf.getvalue()).decode())
else:
    buf = io.BytesIO(base64.b64decode(sys.stdin.readline().strip()))
    try:
        print(json.dumps(a.DatumReader(writer,load(sys.argv[1])).read(a.BinaryDecoder(buf))))
    except Exception as err:
        print(f'{type(err).__name__}: {str(err).splitlines()[0]}')
        sys.exit(2)
