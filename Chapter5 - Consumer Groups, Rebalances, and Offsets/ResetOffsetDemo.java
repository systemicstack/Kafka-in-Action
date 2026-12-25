import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
public class ResetOffsetDemo {
 public static void main(String[] a) throws Exception {
  String topic=a[0], group=a[1]; int limit=Integer.parseInt(a[2]);
  boolean commit=Boolean.parseBoolean(a[3]);
  int expect=Integer.parseInt(a[4]);
  Properties p=new Properties();
  p.put("bootstrap.servers","127.0.0.1:19095");
  p.put("group.id",group);p.put("enable.auto.commit","false");
  p.put("auto.offset.reset","earliest");p.put("max.poll.records","1");
  int read=0;boolean pass=false;
  try(var c=new KafkaConsumer<String,String>(p,new StringDeserializer(),new StringDeserializer())){
   c.subscribe(List.of(topic));long deadline=System.nanoTime()+Duration.ofSeconds(30).toNanos();
   while(read<limit && System.nanoTime()<deadline){
    for(var r:c.poll(Duration.ofMillis(250))){
     if (r.partition()!=0)throw new IllegalStateException("Unexpected partition "+r.partition());
     if(read==0 && r.offset()!=expect)throw new IllegalStateException("Expected first offset "+expect+" but received "+r.offset());
     System.out.printf("%s READ P0 OFFSET %d  %s%n",group,r.offset(),r.key());read++;
     if(commit){
      c.commitSync(Map.of(new TopicPartition(topic,0),new OffsetAndMetadata(r.offset()+1)));
      System.out.printf("%s COMMITTED P0 NEXT %d%n",group,r.offset()+1);
     }
    }
   }
   pass=read==limit;
  }
  if(!pass)throw new IllegalStateException("Read "+read+" of "+limit);
 }
}
