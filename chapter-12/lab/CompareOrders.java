import com.fasterxml.jackson.databind.*;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;

public class CompareOrders {
  static final ObjectMapper JSON = new ObjectMapper();
  static String field(String value, String field) {
    try { return JSON.readTree(value).get(field).asText(); }
    catch (Exception badFixture) { throw new IllegalArgumentException(badFixture); }
  }
  public static void main(String[] args) {
    String prefix = args[0];
    Properties cfg = new Properties();
    cfg.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:19195");
    cfg.put(StreamsConfig.APPLICATION_ID_CONFIG, prefix + "java-app");
    cfg.put(StreamsConfig.STATE_DIR_CONFIG, args[1]);
    cfg.put("auto.offset.reset", "earliest");
    cfg.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
    cfg.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 0);
    cfg.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
    var strings = Serdes.String();
    var longs = Serdes.Long();
    StreamsBuilder builder = new StreamsBuilder();
    KStream<String,String> accepted = builder
      .stream(prefix + "raw", Consumed.with(strings, strings))
      .filter((key, order) -> "ACCEPT".equals(field(order, "status")));
    accepted.to(prefix + "java-accepted", Produced.with(strings, strings));
    accepted.groupBy((key, order) -> field(order, "region"), Grouped.with(strings, strings))
      .count(Materialized.with(strings, longs)).toStream()
      .to(prefix + "java-count", Produced.with(strings, longs));
    final KafkaStreams app = new KafkaStreams(builder.build(), cfg);
    Runtime.getRuntime().addShutdownHook(new Thread(app::close));
    app.setStateListener((state, old) -> System.out.println("JAVA STATE | " + state));
    app.start();
  }
}
