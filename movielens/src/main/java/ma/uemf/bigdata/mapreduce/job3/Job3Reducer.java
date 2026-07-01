package ma.uemf.bigdata.mapreduce.job3;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;
import java.util.*;

/**
 * Job 3 (Bonus) — Reducer : Top films par genre
 * Projet 4 — Personne A
 *
 * Rôle : Pour chaque genre, calculer la moyenne des ratings par film
 *        et émettre le Top N (défaut = 10) triés par note décroissante.
 *
 * Entrée  : Text(Genre)  →  Iterable<Text>("MovieID|Title|Rating")
 * Sortie  : Text(Genre)  →  Text("Rang|Title|AvgRating|NbRatings")
 *
 * Exemple de sortie :
 *   Action    1|The Matrix (1999)|4.47|1198
 *   Action    2|Star Wars: Ep. IV (1977)|4.36|2991
 *   Comedy    1|Dr. Strangelove... (1964)|4.39|423
 */
public class Job3Reducer extends Reducer<Text, Text, Text, Text> {

    private static final int TOP_N = 10;

    private final Text outValue = new Text();

    /** Conteneur d'agrégation pour un film : somme des ratings + comptage */
    private static class FilmStats {
        String title;
        double ratingSum = 0.0;
        int    count     = 0;

        FilmStats(String title) {
            this.title = title;
        }

        double average() {
            return count > 0 ? ratingSum / count : 0.0;
        }
    }

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        String genre = key.toString();

        // Accumulation : {movieId → FilmStats}
        Map<Integer, FilmStats> statsMap = new HashMap<>();

        for (Text val : values) {
            String[] parts = val.toString().split("\\|", 3);
            if (parts.length != 3) continue;

            try {
                int    movieId = Integer.parseInt(parts[0].trim());
                String title   = parts[1].trim();
                double rating  = Double.parseDouble(parts[2].trim());

                statsMap.computeIfAbsent(movieId, k -> new FilmStats(title))
                        .ratingSum += rating;
                statsMap.get(movieId).count++;

            } catch (NumberFormatException e) {
                context.getCounter("Job3", "VALEURS_REDUCER_INVALIDES").increment(1);
            }
        }

        if (statsMap.isEmpty()) return;

        // ── Filtre anti-biais : exclure les films avec moins de 50 ratings ──────
        // Sans ce filtre, un film noté une seule fois avec 5.0 écraserait
        // des classiques avec des centaines de votes (ex : Ulysses 1954, 1 seul rating).
        // Seuil 50 = compromis entre représentativité statistique et complétude du top.
        statsMap.entrySet().removeIf(e -> e.getValue().count < 50);

        if (statsMap.isEmpty()) return;

        // Tri : moyenne décroissante, puis nombre de ratings décroissant
        List<Map.Entry<Integer, FilmStats>> sorted = new ArrayList<>(statsMap.entrySet());
        sorted.sort((a, b) -> {
            int cmp = Double.compare(b.getValue().average(), a.getValue().average());
            if (cmp != 0) return cmp;
            return Integer.compare(b.getValue().count, a.getValue().count);
        });

        // Émission du Top N
        int limit = Math.min(TOP_N, sorted.size());
        for (int rank = 0; rank < limit; rank++) {
            FilmStats stats = sorted.get(rank).getValue();
            outValue.set(String.format("%d|%s|%.2f|%d",
                    rank + 1,
                    stats.title,
                    stats.average(),
                    stats.count));
            context.write(key, outValue);
        }
    }
}