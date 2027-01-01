import java.util.*; import java.time.Duration; import org.apache.kafka.common.serialization.*;
import org.apache.kafka.streams.*; import org.apache.kafka.streams.kstream.*; import org.apache.kafka.streams.processor.api.*;
/** The same join of two streams, written with Java Kafka Streams. Args: app left output seconds [brokers [outer]] */
public class Join {
  /** Puts "partition|offset|" in front of the value, to name pairs the way the Go worker does. */
  static class Where extends ContextualFixedKeyProcessor<String, String, String> {
    public void process(FixedKeyRecord<String, String> r) {
      var m = context().recordMetadata().get();
      context().forward(r.withValue(m.partition() + "|" + m.offset() + "|" + r.value()));
    }
  }
  public static void main(String[] a) throws Exception {
    Properties p = new Properties();
    p.put("application.id", a[0]); p.put("bootstrap.servers", a.length > 4 ? a[4] : "localhost:9092"); p.put("processing.guarantee", "exactly_once_v2");
    p.put("group.protocol", "streams"); p.put("auto.offset.reset", "earliest");
    p.put("num.stream.threads", 2); p.put("state.dir", "/tmp/jstate-" + a[0]);
    p.put("default.key.serde", Serdes.StringSerde.class); p.put("default.value.serde", Serdes.StringSerde.class);
    StreamsBuilder b = new StreamsBuilder();
    KStream<String, String> l = b.<String, String>stream(a[1]).processValues(Where::new), r = b.<String, String>stream(a[1] + "-right").processValues(Where::new);
    var near = JoinWindows.ofTimeDifferenceAndGrace(Duration.ofSeconds(1), Duration.ofSeconds(15));
    if (a.length > 5 && a[5].equals("outer"))
      l.outerJoin(r, (x, y) -> { // gives "partition|left|right=values"
        String[] f = (x != null ? x : y).split("\\|");
        if (y == null) return f[0] + "|" + f[1] + "|-=" + f[2];
        if (x == null) return f[0] + "|-|" + f[1] + "=" + f[2];
        String[] g = y.split("\\|");
        return f[0] + "|" + f[1] + "|" + g[1] + "=" + f[2] + "," + g[2];
      }, near).map((k, v) -> KeyValue.pair(v.split("=")[0], v.split("=")[1])).to(a[2]);
    else
    l.join(r, (x, y) -> x + "|" + y, near)
        .map((k, v) -> { String[] f = v.split("\\|"); return KeyValue.pair(f[0] + "|" + f[1] + "|" + f[4], f[2] + "," + f[5]); }).to(a[2]);
    KafkaStreams s = new KafkaStreams(b.build(), p);
    Runtime.getRuntime().addShutdownHook(new Thread(() -> s.close(Duration.ofSeconds(10))));
    s.start(); Thread.sleep(Long.parseLong(a[3]) * 1000); System.exit(0);
  }
}
