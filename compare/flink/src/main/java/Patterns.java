import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.io.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.functions.PatternProcessFunction;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

/** Reads patterns and inputs, one JSON object a line, and adds the matches Flink CEP finds. */
public class Patterns {
    // key (input number), letter, position
    static SimpleCondition<Tuple3<String, String, Integer>> fits(String letters) {
        return SimpleCondition.of(e -> letters.contains(e.f1));
    }

    static Pattern<Tuple3<String, String, Integer>, ?> build(JsonNode s) {
        var skip = switch (s.get("overlap").asInt()) {
            case 1 -> AfterMatchSkipStrategy.skipToNext();
            case 2 -> AfterMatchSkipStrategy.skipPastLastEvent();
            default -> AfterMatchSkipStrategy.noSkip();
        };
        Pattern<Tuple3<String, String, Integer>, Tuple3<String, String, Integer>> p = null;
        int i = 0;
        for (JsonNode t : s.get("steps")) {
            String name = "" + i;
            if (!t.get("without").asText().isEmpty()) p = p.notFollowedBy("not" + i).where(fits(t.get("without").asText()));
            if (i == 0) p = Pattern.begin(name, skip);
            else p = switch (t.get("after").asInt()) {
                case 1 -> p.next(name);
                case 2 -> p.followedByAny(name);
                default -> p.followedBy(name);
            };
            p = p.where(fits(t.get("fits").asText()));
            int min = t.get("min").asInt(), max = t.get("max").asInt();
            if (max != 1 || min != 1) {
                p = max < 0 ? p.timesOrMore(min) : p.times(min, max);
                switch (t.get("between").asInt()) {
                    case 1 -> p = p.consecutive();
                    case 2 -> p = p.allowCombinations();
                }
                if (!t.get("until").asText().isEmpty()) p = p.until(fits(t.get("until").asText()));
                if (t.get("greedy").asBoolean()) p = p.greedy();
            }
            if (t.get("optional").asBoolean()) p = p.optional();
            i++;
        }
        if (!s.get("absent").asText().isEmpty()) p = p.notFollowedBy("absent").where(fits(s.get("absent").asText()));
        return p.within(Duration.ofSeconds(s.get("within").asInt()));
    }

    public static void main(String[] a) throws Exception {
        var json = new ObjectMapper();
        List<ObjectNode> cases = new ArrayList<>();
        for (String l : Files.readAllLines(Path.of(a[0]))) cases.add((ObjectNode) json.readTree(l));
        try (var out = new PrintWriter(a[1])) {
            for (int from = 0; from < cases.size(); from += 40) {
                var env = StreamExecutionEnvironment.createLocalEnvironment(1);
                org.apache.flink.streaming.api.datastream.DataStream<String> all = null;
                var part = cases.subList(from, Math.min(cases.size(), from + 40));
                Map<Integer, List<List<String>>> found = new HashMap<>();
                for (int n = 0; n < part.size(); n++) {
                    JsonNode s = part.get(n);
                    List<Tuple3<String, String, Integer>> events = new ArrayList<>();
                    List<List<String>> lists = new ArrayList<>();
                    for (int k = 0; k < s.get("inputs").size(); k++) {
                        String in = s.get("inputs").get(k).asText();
                        lists.add(new ArrayList<>());
                        for (int i = 0; i < in.length(); i++) events.add(Tuple3.of("" + k, in.substring(i, i + 1), i));
                    }
                    Pattern<Tuple3<String, String, Integer>, ?> p;
                    try { p = build(s); } catch (Exception e) { System.out.println("skipped: " + e.getMessage()); continue; }
                    found.put(n, lists);
                    events.sort(Comparator.comparing(e -> e.f2));
                    var in = env.fromData(events, Types.TUPLE(Types.STRING, Types.STRING, Types.INT))
                        .assignTimestampsAndWatermarks(WatermarkStrategy.<Tuple3<String, String, Integer>>forMonotonousTimestamps()
                            .withTimestampAssigner((e, x) -> e.f2 * 1000L))
                        .keyBy(e -> e.f0);
                    final int number = n;
                    var matches = CEP.pattern(in, p).inEventTime().process(new PatternProcessFunction<Tuple3<String, String, Integer>, String>() {
                        @Override public void processMatch(Map<String, List<Tuple3<String, String, Integer>>> m, Context c, Collector<String> o) {
                            TreeMap<Integer, String> at = new TreeMap<>();
                            String key = "";
                            for (var e : m.entrySet()) for (var v : e.getValue()) { at.put(v.f2, e.getKey() + "@" + v.f2); key = v.f0; }
                            o.collect(number + ";" + key + ";" + String.join(" ", at.values()));
                        }
                    }, Types.STRING);
                    all = all == null ? matches : all.union(matches);
                }
                try (var it = all.executeAndCollect()) {
                    while (it.hasNext()) {
                        String[] f = it.next().split(";");
                        found.get(Integer.parseInt(f[0])).get(Integer.parseInt(f[1])).add(f[2]);
                    }
                }
                for (int n = 0; n < part.size(); n++) {
                    if (!found.containsKey(n)) continue;
                    ArrayNode f = part.get(n).putArray("flink");
                    for (var l : found.get(n)) { Collections.sort(l); f.add(String.join(",", l)); }
                    out.println(json.writeValueAsString(part.get(n)));
                }
            }
        }
    }
}
