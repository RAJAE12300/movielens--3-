package ma.uemf.bigdata.mapreduce.job2;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;
import java.util.*;

public class Job2Reducer extends Reducer<Text, Text, Text, Text> {
    private static final int TOP_N = 10;

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        Map<String, Double> userRatings   = new HashMap<>();
        Map<String, Integer> cooccurrence = new HashMap<>();

        for (Text val : values) {
            String v = val.toString();
            if (v.startsWith("R:")) {
                String[] p = v.substring(2).split(":");
                if (p.length == 2) {
                    try {
                        userRatings.put(p[0], Double.parseDouble(p[1]));
                    } catch (NumberFormatException ignored) {}
                }
            } else if (v.startsWith("C:")) {
                String[] p = v.substring(2).split(":");
                if (p.length == 2) {
                    try {
                        cooccurrence.merge(p[0],
                                Integer.parseInt(p[1]), Integer::sum);
                    } catch (NumberFormatException ignored) {}
                }
            }
        }

        if (userRatings.isEmpty()) return;

        Map<String, Double> scores = new HashMap<>();
        for (Map.Entry<String, Double> rEntry : userRatings.entrySet()) {
            double rating = rEntry.getValue();
            for (Map.Entry<String, Integer> cEntry : cooccurrence.entrySet()) {
                String candidate = cEntry.getKey();
                if (userRatings.containsKey(candidate)) continue;
                double score = cEntry.getValue() * rating;
                scores.merge(candidate, score, Double::sum);
            }
        }

        List<Map.Entry<String, Double>> sorted = new ArrayList<>(scores.entrySet());
        sorted.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));

        StringBuilder sb = new StringBuilder();
        int limit = Math.min(TOP_N, sorted.size());
        for (int i = 0; i < limit; i++) {
            if (i > 0) sb.append("|");
            sb.append(sorted.get(i).getKey())
                    .append(":")
                    .append(String.format("%.1f", sorted.get(i).getValue()));
        }

        if (sb.length() > 0) {
            context.write(key, new Text(sb.toString()));
        }
    }
}
