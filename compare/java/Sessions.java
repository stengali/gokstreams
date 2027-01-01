import java.util.*; import java.time.Duration; import org.apache.kafka.common.serialization.*; import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.*; import org.apache.kafka.streams.kstream.*; import org.apache.kafka.streams.state.*;
/** The same sessions (or, with a last argument "sliding", sliding windows), written with Java Kafka Streams. Args: app input output seconds [brokers [sliding]] */
public class Sessions {
  public static void main(String[] a) throws Exception {
    Properties p = new Properties();
    p.put("application.id", a[0]); p.put("bootstrap.servers", a.length > 4 ? a[4] : "localhost:9092"); p.put("processing.guarantee", "exactly_once_v2");
    p.put("group.protocol", "streams"); p.put("auto.offset.reset", "earliest");
    p.put("num.stream.threads", 2); p.put("state.dir", "/tmp/jstate-" + a[0]);
    p.put("default.key.serde", Serdes.StringSerde.class); p.put("default.value.serde", Serdes.StringSerde.class);
    StreamsBuilder b = new StreamsBuilder();
    Aggregator<String, String, String> add = (k, v, old) -> { String[] f = old.split(","); return (Long.parseLong(f[0]) + 1) + "," + (Long.parseLong(f[1]) + Long.parseLong(v)); };
    var grouped = b.<String, String>stream(a[1]).groupByKey();
    if (a.length > 5 && a[5].equals("sliding"))
      grouped.windowedBy(SlidingWindows.ofTimeDifferenceAndGrace(Duration.ofSeconds(2), Duration.ofSeconds(3)))
          .aggregate(() -> "0,0", add, Materialized.<String, String, WindowStore<Bytes, byte[]>>as("sliding").withKeySerde(Serdes.String()).withValueSerde(Serdes.String()))
          .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
          .toStream().map((k, v) -> KeyValue.pair(k.key() + "|" + k.window().end(), v)).to(a[2]);
    else
      grouped.windowedBy(SessionWindows.ofInactivityGapAndGrace(Duration.ofSeconds(1), Duration.ofSeconds(3)))
          .aggregate(() -> "0,0", add, (k, x, y) -> { String[] f = x.split(","), g = y.split(","); return (Long.parseLong(f[0]) + Long.parseLong(g[0])) + "," + (Long.parseLong(f[1]) + Long.parseLong(g[1])); },
              Materialized.<String, String, SessionStore<Bytes, byte[]>>as("sessions").withKeySerde(Serdes.String()).withValueSerde(Serdes.String()))
          .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
          .toStream().map((k, v) -> KeyValue.pair(k.key() + "|" + k.window().start() + "|" + k.window().end(), v)).to(a[2]);
    KafkaStreams s = new KafkaStreams(b.build(), p);
    Runtime.getRuntime().addShutdownHook(new Thread(() -> s.close(Duration.ofSeconds(10))));
    s.start(); Thread.sleep(Long.parseLong(a[3]) * 1000); System.exit(0);
  }
}
