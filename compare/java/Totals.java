import java.util.*; import java.time.Duration; import org.apache.kafka.common.serialization.*; import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.*; import org.apache.kafka.streams.kstream.*; import org.apache.kafka.streams.state.KeyValueStore;
/** The same totals, written with Java Kafka Streams. Args: app input output */
public class Totals {
  static String add(String old, long v) {
    long n = 0, sum = 0, h = 0;
    if (old != null && !old.isEmpty()) { String[] f = old.split(","); n = Long.parseLong(f[0]); sum = Long.parseLong(f[1]); h = Long.parseLong(f[2]); }
    return (n + 1) + "," + (sum + v) + "," + (h * 31 + v);
  }
  public static void main(String[] a) throws Exception {
    Properties p = new Properties();
    p.put("application.id", a[0]); p.put("bootstrap.servers", "localhost:9092"); p.put("processing.guarantee", "exactly_once_v2");
    p.put("group.protocol", "streams"); p.put("auto.offset.reset", "earliest"); p.put("statestore.cache.max.bytes", 0);
    p.put("num.stream.threads", 2); p.put("replication.factor", 1); p.put("state.dir", "/tmp/jstate-" + a[0]);
    p.put("default.key.serde", Serdes.StringSerde.class); p.put("default.value.serde", Serdes.StringSerde.class);
    StreamsBuilder b = new StreamsBuilder();
    b.<String, String>stream(a[1]).groupByKey().aggregate(() -> "", (k, v, old) -> add(old, Long.parseLong(v)),
        Materialized.<String, String, KeyValueStore<Bytes, byte[]>>as("totals")).toStream().to(a[2]);
    KafkaStreams s = new KafkaStreams(b.build(), p);
    Runtime.getRuntime().addShutdownHook(new Thread(() -> s.close(Duration.ofSeconds(10))));
    s.start(); Thread.sleep(Long.parseLong(a[3]) * 1000); System.exit(0);
  }
}
