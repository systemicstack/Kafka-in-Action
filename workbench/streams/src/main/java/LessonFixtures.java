import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;

public class LessonFixtures {
    static final Instant BASE=Instant.parse("2026-01-01T10:00:00Z");
    static final Serdes.StringSerde S=new Serdes.StringSerde();
    static Properties props(String id) {
        var p=new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG,id);
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,"127.0.0.1:19195");
        p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,Serdes.StringSerde.class);
        p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,Serdes.StringSerde.class);
        return p;
    }
    static void check(boolean pass,Object evidence) {
        if (!pass) throw new IllegalStateException(String.valueOf(evidence));
    }
    static Topology topology() {return topology("");}
    static Topology topology(String prefix) {
        var b=new StreamsBuilder();
        var reference=b.table(prefix+"products",Consumed.with(S,S),Materialized.as("product-state"));
        if(!prefix.isEmpty()) reference.toStream().to(prefix+"reference-ready",Produced.with(S,S));
        var orders=b.stream(prefix+"raw-orders",Consumed.with(S,S)).filter((k,v)->v!=null&&v.split(",",-1).length==3)
            .mapValues((key,v)->String.join(",",v.split(",",-1)[0],v.split(",",-1)[1],key));
        var branches=orders.split(Named.as("route-"))
            .branch((k,v)->v.startsWith("REVIEW,"),Branched.as("review"))
            .defaultBranch(Branched.as("accepted"));
        branches.get("route-review").to(prefix+"review-orders",Produced.with(S,S));
        branches.get("route-accepted")
            .selectKey((order,v)->v.split(",")[1])
            .repartition(Repartitioned.<String,String>as("by-product").withKeySerde(S).withValueSerde(S))
            .leftJoin(reference,(order,product)->order+","+(product==null?"MISSING_REFERENCE":product),Joined.with(S,S,S))
            .to(prefix+"accepted-orders",Produced.with(S,S));
        return b.build();
    }
    static void routes(){
        var top=topology();
        try(var t=new TopologyTestDriver(top,props("module10-fixture"),BASE)){
            var products=t.createInputTopic("products",S.serializer(),S.serializer());
            var raw=t.createInputTopic("raw-orders",S.serializer(),S.serializer());
            var accepted=t.createOutputTopic("accepted-orders",S.deserializer(),S.deserializer());
            var review=t.createOutputTopic("review-orders",S.deserializer(),S.deserializer());
            products.pipeInput("P8","Notebook",BASE);
            raw.pipeInput("A104","ACCEPT,P8,private-metadata",BASE.plusSeconds(1));
            raw.pipeInput("B205","REVIEW,P8,private-metadata",BASE.plusSeconds(2));
            raw.pipeInput("C306","ACCEPT,P9,private-metadata",BASE.plusSeconds(3));
            raw.pipeInput("INVALID","bad",BASE.plusSeconds(4));
            var a=accepted.readKeyValuesToList();
            var r=review.readKeyValuesToList();
            check(a.equals(List.of(KeyValue.pair("P8","ACCEPT,P8,A104,Notebook"),KeyValue.pair("P9","ACCEPT,P9,C306,MISSING_REFERENCE"))),a);
            check(r.equals(List.of(KeyValue.pair("B205","REVIEW,P8,B205"))),r);
            check(top.describe().toString().contains("by-product-repartition"),top.describe());
            System.out.println("TOPOLOGY"+System.lineSeparator()+top.describe());
            System.out.println("ACCEPTED "+a);
            System.out.println("REVIEW "+r);
            System.out.println("PASS | filter, projection, branch, repartition, and unmatched reference handled");
        }
    }
    static Topology windowTopology(Duration grace,String prefix){
        var b=new StreamsBuilder();
        var counts=b.stream(prefix+"orders-by-region",Consumed.with(S,S))
          .groupByKey(Grouped.with(S,S))
          .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(5),grace))
          .count(Materialized.as("region-window-counts"));
        counts.toStream().selectKey((key,v)->key.key()+"@"+(key.window().start()-BASE.toEpochMilli())/1000)
          .to(prefix+"window-updates",Produced.with(S,Serdes.Long()));
        if(!prefix.isEmpty()){
          counts.suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
           .toStream().selectKey((key,v)->key.key()+"@"+(key.window().start()-BASE.toEpochMilli())/1000)
           .to(prefix+"window-final",Produced.with(S,Serdes.Long()));
        }
        return b.build();
    }
    static List<KeyValue<String,Long>> windows(Duration grace){
        try(var t=new TopologyTestDriver(windowTopology(grace,""),props("m11-grace-"+grace.toSeconds()),BASE)){
            var in=t.createInputTopic("orders-by-region",S.serializer(),S.serializer());
            var out=t.createOutputTopic("window-updates",S.deserializer(),Serdes.Long().deserializer());
            in.pipeInput("east","A104",BASE);                  // window 0
            in.pipeInput("east","B205",BASE.plusSeconds(300)); // new window at exact edge
            in.pipeInput("east","C306",BASE.plusSeconds(330)); // advance stream time
            in.pipeInput("east","D407",BASE.plusSeconds(299)); // prior window, before grace closes
            in.pipeInput("east","E508",BASE.plusSeconds(361)); // close prior window
            in.pipeInput("east","F609",BASE.plusSeconds(298)); // too late with either policy
            return out.readKeyValuesToList();
        }
    }
    static void time(){
        var no=windows(Duration.ZERO);
        var min=windows(Duration.ofMinutes(1));
        var late=KeyValue.pair("east@0",2L);
        check(!no.contains(late)&&min.contains(late),List.of(no,min));
        check(no.size()==4&&min.size()==5&&no.contains(KeyValue.pair("east@300",1L)),List.of(no,min));
        System.out.println("GRACE 0 SECONDS "+no);
        System.out.println("GRACE 60 SECONDS "+min);
        System.out.println("PASS | exact boundary, within-grace late count, and too-late rejection verified");
    }
    public static void main(String[] args){ if("routes".equals(args[0]))routes();else if("windows".equals(args[0]))time();else throw new IllegalArgumentException(args[0]); }
}
