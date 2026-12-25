import java.nio.file.Files;
import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;

public class OrderEnrichment {
  static Topology orders(String input, String output) {
    StreamsBuilder plan = new StreamsBuilder();
    plan.stream(input, Consumed.with(Serdes.String(), Serdes.String()))
        .filter((id, order) -> order != null && order.contains("\"region\""))
        .mapValues(order -> order.substring(0, order.lastIndexOf('}')) + ",\"lane\":\"accepted\"}")
        .to(output, Produced.with(Serdes.String(), Serdes.String()));
    return plan.build();
  }
  public static void main(String[] args) throws Exception {
    Properties config = new Properties();
    config.put(StreamsConfig.APPLICATION_ID_CONFIG, "lesson-enrichment-" + ProcessHandle.current().pid());
    config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:19391,127.0.0.1:19392,127.0.0.1:19393");
    config.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("lesson-e13-state-").toString());
    config.put("auto.offset.reset", "earliest");
    if (args.length > 0 && args[0].equals("live")) {
      try (KafkaStreams streams = new KafkaStreams(orders(args[1], args[2]), config)) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> streams.close(Duration.ofSeconds(8))));
        streams.start();
        Thread.sleep(Duration.ofMinutes(2).toMillis());
      }
      return;
    }
    try (TopologyTestDriver driver = new TopologyTestDriver(orders("input-orders", "enriched-orders"), config)) {
      var in = driver.createInputTopic("input-orders", Serdes.String().serializer(), Serdes.String().serializer());
      var out = driver.createOutputTopic("enriched-orders", Serdes.String().deserializer(), Serdes.String().deserializer());
      in.pipeInput("A104", "{\"order_id\":\"A104\",\"region\":\"east\"}");
      var mapped = out.readKeyValue();
      String expected = "{\"order_id\":\"A104\",\"region\":\"east\",\"lane\":\"accepted\"}";
      if (!mapped.key.equals("A104") || !mapped.value.equals(expected) || !out.isEmpty()) {
        throw new AssertionError("record, destination, or output count differs");
      }
      System.out.println("INPUT | A104, region=east");
      System.out.println("OBSERVED DESTINATION | enriched-orders");
      System.out.println("OBSERVED FIELDS | order_id=A104, region=east, lane=accepted");
      if (mapped.value.equals("{\"order_id\":\"A104\",\"lane\":\"accepted\"}")) {
        throw new AssertionError("the deliberately wrong expectation should fail");
      }
      System.out.println("NEGATIVE ASSERTION | expected failure for an output missing region");
      System.out.println("PASS | deterministic topology test; no broker connection exercised");
    }
  }
}
