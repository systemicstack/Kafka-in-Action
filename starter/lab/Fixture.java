import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import java.util.*;
import java.util.concurrent.*;
import java.nio.charset.StandardCharsets;

class Fixture {
    static Properties config(String port) {
        Properties p = new Properties();
        p.put("bootstrap.servers", "127.0.0.1:" + port);
        p.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("acks", "all");
        p.put("enable.idempotence", "true");
        p.put("compression.type", "none");
        p.put("linger.ms", "0");
        p.put("request.timeout.ms", "1600");
        p.put("delivery.timeout.ms", "6000");
        p.put("max.block.ms", "12000");
        return p;
    }
    static void docker(String action) throws Exception {
        Process p = new ProcessBuilder("docker", action, "kafka-v2-deadline-kafka-1").start();
        if (p.waitFor() != 0) throw new IllegalStateException(new String(p.getErrorStream().readAllBytes()));
    }
    public static void main(String[] args) throws Exception {
        String mode = args[0], param = args[1];
        Properties p = config(mode.equals("result") ? "19297" : "19296");
        Map<String,String> options = Map.of();
        int count = 1;
        String topic;
        if (mode.equals("seed")) {
            topic = "v2-orders-lanes";
            count = 2;
        } else if (mode.equals("orders")) {
            if (!Set.of("none", "order-id", "update-id").contains(param)) throw new IllegalArgumentException(param);
            topic = switch(param) {
                case "none" -> "v2-producer-no-key";
                case "order-id" -> "v2-producer-order-key";
                default -> "v2-producer-update-key";
            };
            count = 3;
        } else if (mode.equals("result")) {
            if (!Set.of("confirmed", "rejected", "deadline").contains(param)) throw new IllegalArgumentException(param);
            topic = "v2-delivery-" + param + (System.getenv("V2_REHEARSE") == null ? "" : "-rehearse-" + System.currentTimeMillis()) + System.getenv().getOrDefault("V2_TAKE_SUFFIX", "");
            if (param.equals("rejected")) options = Map.of("max.message.bytes","1024");
        } else throw new IllegalArgumentException(mode);

        try (Admin admin = Admin.create(Map.of("bootstrap.servers",p.getProperty("bootstrap.servers")))) {
            admin.createTopics(List.of(new NewTopic(topic,count,(short)1).configs(options))).all().get(15,TimeUnit.SECONDS);
        }
        try (KafkaProducer<String,String> producer = new KafkaProducer<>(p)) {
            if (mode.equals("seed")) {
                String[] ids = {"A104","A105","B207","B208"};
                for (int i = 0; i < ids.length; i++) {
                    var m = producer.send(new ProducerRecord<>(topic,i/2,ids[i],"OrderPlaced")).get();
                    if (m.partition()!=i/2 || m.offset()!=i%2) throw new IllegalStateException("Seed mismatch");
                    System.out.printf("Seeded %s  partition=%d  offset=%d%n",ids[i],m.partition(),m.offset());
                }
            } else if (mode.equals("orders")) {
                System.out.println("Topic: "+topic+" | partitions: "+count);
                System.out.printf("%-9s %-11s %-9s %-11s %9s %7s%n","ORDER","UPDATE ID","STATE","KEY","PARTITION","OFFSET");
                String[] states = {"Created","Paid","Shipped"};
                Map<String,Integer> orderPartition = new HashMap<>();
                for(int i=0;i<6;i++) {
                    String id = i%2==0 ? "A104" : "B207";
                    String uid = "U"+(i+1);
                    String state = states[i/2];
                    String key = switch(param) {case "none" -> null; case "order-id" -> id; default -> uid;};
                    var m = producer.send(new ProducerRecord<>(topic,key,id+"|"+uid+"|"+state)).get();
                    if(param.equals("order-id") && orderPartition.getOrDefault(id,m.partition())!=m.partition())
                        throw new IllegalStateException("Order updates split");
                    orderPartition.put(id,m.partition());
                    System.out.printf("%-9s %-11s %-9s %-11s %9d %7d%n", id,uid,state,key==null?"(unset)":key,m.partition(),m.offset());
                }
            } else {
                String value = param.equals("rejected") ? "x".repeat(4096) : "A104|PaymentAccepted";
                System.out.printf("Case: %s | acks=all | idempotence=true%n",param);
                System.out.printf("Value: %d bytes | topic batch limit: %s%n",
                    value.getBytes(StandardCharsets.UTF_8).length,param.equals("rejected")?"1024 bytes":"broker default");
                // Warm the producer's own metadata cache before the isolated interruption.
                producer.partitionsFor(topic);
                boolean deadline = param.equals("deadline");
                try {
                    if (deadline) {
                        System.out.println("Topic metadata loaded. Pausing the disposable broker.");
                        docker("pause");
                    }
                    final var start = System.nanoTime();
                    var delivery = producer.send(new ProducerRecord<>(topic,"A104",value));
                    System.out.println("Send queued. Waiting for producer delivery result.");
                    try {
                        RecordMetadata m = delivery.get();
                        if(!param.equals("confirmed")) throw new IllegalStateException("Expected failure");
                        System.out.printf("CONFIRMED | %s | partition=%d | offset=%d%n",m.topic(),m.partition(),m.offset());
                    } catch(ExecutionException ex) {
                        Throwable cause=ex.getCause();
                        long elapsed=(System.nanoTime()-start)/1_000_000;
                        if(param.equals("rejected") && cause instanceof RecordTooLargeException) {
                            String raw = cause.getMessage();
                            if(raw.contains("max.request.size") || raw.contains("buffer.memory"))
                                throw new IllegalStateException("Rejected by local client",cause);
                            System.out.printf("REJECTED | %s%n",cause.getClass().getSimpleName());
                        } else if(deadline && cause instanceof TimeoutException && cause.getMessage().contains("Expiring") && elapsed>=5500) {
                            System.out.printf("DEADLINE | %s | %.1f s%n",cause.getClass().getSimpleName(),elapsed/1000.0);
                        } else throw ex;
                        System.out.println("Producer detail: " + cause.getMessage());
                    }
                } finally {
                    if(deadline) {
                        docker("unpause");
                        System.out.println("Disposable broker resumed.");
                    }
                }
            }
        }
    }
}
