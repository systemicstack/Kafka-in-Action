import java.util.*;
import java.util.concurrent.*;
import java.time.Duration;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

public class Lab {
  static final String BOOT = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "127.0.0.1:19095");
  static Properties base(){var p=new Properties(); p.put("bootstrap.servers",BOOT);p.put("request.timeout.ms","4000");p.put("default.api.timeout.ms","6000");return p;}
  static void out(String s){System.out.println(s);System.out.flush();}
  static String parts(Collection<TopicPartition> p){return p.stream().map(TopicPartition::partition).sorted().map(i->"P"+i).toList().toString();}
  public static void main(String[] a) throws Exception {
    String cmd=a[0], topic=a[1];
    if(cmd.equals("ready")) {try(var admin=Admin.create(base())){out("Broker ready: "+admin.describeCluster().clusterId().get(6,TimeUnit.SECONDS));}return;}
    if(cmd.equals("topic")) {try(var admin=Admin.create(base())){admin.createTopics(List.of(new NewTopic(topic,3,(short)1))).all().get(8,TimeUnit.SECONDS);out(topic+" has partitions P0, P1, P2");}return;}
    if(cmd.equals("seed")) {
      int n=Integer.parseInt(a[2]), start=Integer.parseInt(a[3]); int target=a.length>4?Integer.parseInt(a[4]):-1;
      try(var producer=new KafkaProducer<String,String>(base(),new StringSerializer(),new StringSerializer())){
        for(int i=start;i<start+n;i++)for(int p=0;p<3;p++)if(target==-1||target==p) producer.send(new ProducerRecord<>(topic,p,"order-"+p+"-"+i,"OrderPlaced")).get(6,TimeUnit.SECONDS);
      }
      out("Published "+(target==-1?n*3:n)+" order events "+(target==-1?"across P0, P1, P2":"to P"+target));return;
    }
    String group=a[2];
    if(cmd.equals("status")){
      try(var admin=Admin.create(base())){
        var d=admin.describeConsumerGroups(List.of(group)).describedGroups().get(group).get(8,TimeUnit.SECONDS);
        out("GROUP "+group+"  STATE "+d.state());
        d.members().stream().sorted(Comparator.comparing(MemberDescription::clientId)).forEach(m->out("MEMBER "+m.clientId()+"  "+parts(m.assignment().topicPartitions())));
        var offsets=admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(8,TimeUnit.SECONDS);
        var tp=new TreeMap<Integer,TopicPartition>(); for(int i=0;i<3;i++)tp.put(i,new TopicPartition(topic,i));
        var req=new HashMap<TopicPartition,OffsetSpec>();tp.values().forEach(x->req.put(x,OffsetSpec.latest()));
        var end=admin.listOffsets(req).all().get(8,TimeUnit.SECONDS);
        tp.forEach((i,x)->{var o=offsets.get(x);long e=end.get(x).offset();out("P"+i+"  COMMITTED "+(o==null?"-":o.offset())+"  END "+e+"  LAG "+(o==null?"-":e-o.offset()));});
      } return;
    }
    String member=a[3], mode=a[4]; int delay=Integer.parseInt(a[5]), maxPoll=Integer.parseInt(a[6]);
    var p=base();p.put("group.id",group);p.put("client.id",member); p.put("group.protocol","classic");
    p.put("partition.assignment.strategy","org.apache.kafka.clients.consumer.RangeAssignor");p.put("session.timeout.ms","6000");p.put("heartbeat.interval.ms","1000");
    p.put("enable.auto.commit","false");p.put("auto.offset.reset","earliest");p.put("max.poll.records","1");p.put("max.poll.interval.ms",""+maxPoll);
    try(var c=new KafkaConsumer<String,String>(p,new StringDeserializer(),new StringDeserializer())){
      c.subscribe(List.of(topic),new ConsumerRebalanceListener(){
        public void onPartitionsRevoked(Collection<TopicPartition> t){out(member+" REVOKED "+parts(t));}
        public void onPartitionsAssigned(Collection<TopicPartition> t){out(member+" ASSIGNED "+parts(t));}
        public void onPartitionsLost(Collection<TopicPartition> t){out(member+" LOST "+parts(t));}
      });
      for(;;)for(var r:c.poll(Duration.ofMillis(200))){
        var map=Map.of(new TopicPartition(r.topic(),r.partition()), new OffsetAndMetadata(r.offset()+1));
        String rec="P"+r.partition()+" OFFSET "+r.offset()+" "+r.key();
        if(mode.equals("commit-first")){c.commitSync(map);out(member+" COMMITTED "+(r.offset()+1)+" BEFORE PROCESSING "+rec);Thread.sleep(120000);}
        if(delay>0)Thread.sleep(delay);
        out(member+" PROCESSED "+rec);
        if(mode.equals("before-commit")){out(member+" PAUSED BEFORE COMMIT "+rec);Thread.sleep(120000);}
        try{c.commitSync(map);out(member+" COMMITTED P"+r.partition()+" NEXT "+(r.offset()+1));}catch(CommitFailedException e){out(member+" COMMIT FAILED AFTER LEAVING GROUP");}
      }
    }
  }
}
