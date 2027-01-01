import java.util.*; import java.time.Duration; import org.apache.kafka.common.serialization.*; import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.*; import org.apache.kafka.streams.kstream.*; import org.apache.kafka.streams.state.WindowStore;
/** The same windows, written with Java Kafka Streams. Args: app input output seconds [brokers] */
public class Windows {
  public static void main(String[] a) throws Exception {
    Properties p = new Properties();
    p.put("application.id", a[0]); p.put("bootstrap.servers", a.length > 4 ? a[4] : "localhost:9092"); p.put("processing.guarantee", "exactly_once_v2");
    p.put("group.protocol", "streams"); p.put("auto.offset.reset", "earliest");
    p.put("num.stream.threads", 2); p.put("state.dir", "/tmp/jstate-" + a[0]);
    p.put("default.key.serde", Serdes.StringSerde.class); p.put("default.value.serde", Serdes.StringSerde.class);
    StreamsBuilder b = new StreamsBuilder();
    b.<String, String>stream(a[1]).groupByKey()
        .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofSeconds(2), Duration.ofSeconds(3)).advanceBy(Duration.ofSeconds(1)))
        .aggregate(() -> "0,0", (k, v, old) -> { String[] f = old.split(","); return (Long.parseLong(f[0]) + 1) + "," + (Long.parseLong(f[1]) + Long.parseLong(v)); },
            Materialized.<String, String, WindowStore<Bytes, byte[]>>as("windows").withKeySerde(Serdes.String()).withValueSerde(Serdes.String()))
        .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
        .toStream().map((k, v) -> KeyValue.pair(k.key() + "|" + k.window().start(), v)).to(a[2]);
    KafkaStreams s = new KafkaStreams(b.build(), p);
    Runtime.getRuntime().addShutdownHook(new Thread(() -> s.close(Duration.ofSeconds(10))));
    s.start(); Thread.sleep(Long.parseLong(a[3]) * 1000); System.exit(0);
  }
}
