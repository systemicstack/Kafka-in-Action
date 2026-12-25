import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.StreamsConfig;

public class LiveLesson {
    public static void main(String[] args) throws Exception {
        var mode=args[0]; var prefix=args[1];
        var p=LessonFixtures.props(prefix + "streams");
        p.put(StreamsConfig.STATE_DIR_CONFIG,args[2]);
        p.put("statestore.cache.max.bytes",0);
        p.put("commit.interval.ms",300);
        p.put("auto.offset.reset","earliest");
        p.put("replication.factor",1);
        var topology=switch(mode) {
            case "routes" -> LessonFixtures.topology(prefix);
            case "windows" -> LessonFixtures.windowTopology(Duration.ofSeconds(Long.parseLong(args[3])),prefix);
            default -> throw new IllegalArgumentException(mode);
        };
        var app=new KafkaStreams(topology,p);
        var stop=new CountDownLatch(1);
        app.setStateListener((next,prev)-> {
            if(next==KafkaStreams.State.RUNNING||next==KafkaStreams.State.ERROR)
                System.out.println("STREAMS STATE | "+prev+" -> "+next);
        });
        Runtime.getRuntime().addShutdownHook(new Thread(()-> {app.close(Duration.ofSeconds(8));stop.countDown();}));
        app.setGlobalStateRestoreListener(new StateRestoreListener(){
            @Override public void onRestoreStart(TopicPartition q, String store,long begin,long end) {}
            @Override public void onBatchRestored(TopicPartition q,String store,long end,long count) {}
            @Override public void onRestoreEnd(TopicPartition q,String store,long count) {
                if (count>0) System.out.println("RESTORE READ | store="+store+" | changelog="+q.topic()+" | restored records="+count);
            }
        });
        app.start();
        stop.await();
    }
}
