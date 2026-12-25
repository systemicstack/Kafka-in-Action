"""Observe protections on the same isolated Kafka teaching broker."""
from pathlib import Path
import argparse, socket, ssl, time
from confluent_kafka import Producer, Consumer
from confluent_kafka.admin import AdminClient
from security_fixture import config, permissions, RUNTIME, say

def handshake(trusted):
 context=ssl.create_default_context(cafile=str(RUNTIME/'server.pem')) if trusted else ssl.create_default_context()
 try:
  with socket.create_connection(('127.0.0.1',19417),timeout=5) as conn:
   with context.wrap_socket(conn,server_hostname='localhost') as layer:
    subject=layer.getpeercert()['subject']
    assert trusted and any(item==('commonName','localhost') for level in subject for item in level)
    say('TLS VERIFIED',f'{layer.version()}, server hostname localhost; certificate trusted')
 except ssl.SSLCertVerificationError:
  if trusted:raise
  say('TRUST REJECTED','local demo certificate is not trusted by the control trust store')

def authentication(wrong=False):
 conf=config('orders-reader')
 if wrong:
  got=[]
  conf.update({'sasl.password':'intentionally-wrong-disposable-value','error_cb':lambda err:got.append(err)})
  app=Consumer({**conf,'group.id':'auth-test-only','enable.auto.commit':False})
  try:
   end=time.monotonic()+10
   while time.monotonic()<end:
    app.poll(.3)
    matches=[e for e in got if 'AUTHENTICATION' in e.name()]
    if matches:
     say('IDENTITY REJECTED',matches[0].name()+' after TLS');return
   raise RuntimeError('Expected authentication error was not observed')
  finally:app.close()
 else:
  md=AdminClient(conf).list_topics(timeout=8)
  assert md.brokers
  say('AUTHENTICATED','Kafka metadata response received by the local SASL test identity')

if __name__=='__main__':
 p=argparse.ArgumentParser()
 p.add_argument('case',choices=['transport','identity','scoped-read','separate-writer','layers','matrix'])
 q=p.parse_args().case
 if q=='transport':
  handshake(True);handshake(False);say('PASS','same local TLS listener, only the trust setup changed')
 elif q=='identity':
  handshake(True);authentication();authentication(True);say('PASS','same trusted TLS route; only the test credential changed')
 elif q=='layers':
  handshake(False);handshake(True);authentication(True);authentication();permissions()
 else:
  permissions()
