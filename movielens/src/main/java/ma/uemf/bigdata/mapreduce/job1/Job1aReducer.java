package ma.uemf.bigdata.mapreduce.job1;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;

/**
 * Job 1 — Étape A (Reducer)
 * Projet 4 — Personne A
 *
 * Rôle : Pour chaque utilisateur, collecter tous les films notés,
 *        puis générer toutes les paires (A, B) avec A < B.
 *
 *        Normalisation de l'ordre : on émet toujours (min, max)
 *        pour éviter les doublons (A,B) et (B,A).
 *
 * Entrée  : Text(UserID)  →  Iterable<Text>(MovieID)
 * Sortie  : Text("MovieA,MovieB")  →  IntWritable(1)
 *
 * Complexité : O(k²) par utilisateur ayant noté k films.
 *              Justifié car le calcul est parallélisé par utilisateur.
 */
public class Job1aReducer extends Reducer<Text, Text, Text, IntWritable> {

    private final Text        outKey = new Text();
    private final IntWritable ONE    = new IntWritable(1);

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        // Collecter les films de cet utilisateur (TreeSet = trié + sans doublons)
        TreeSet<Integer> movieSet = new TreeSet<>();

        for (Text val : values) {
            try {
                movieSet.add(Integer.parseInt(val.toString().trim()));
            } catch (NumberFormatException e) {
                context.getCounter("MovieLens", "MOVIE_ID_INVALIDE").increment(1);
            }
        }

        // Convertir en liste triée pour accès par index
        List<Integer> movies = new ArrayList<>(movieSet);
        int n = movies.size();

        if (n < 2) return; // Besoin d'au moins 2 films pour former une paire

        // Générer toutes les paires (A, B) avec A < B
        // movies est trié → movies.get(i) < movies.get(j) pour i < j
        for (int i = 0; i < n; i++) {
            for (int j = i + 1; j < n; j++) {
                int movieA = movies.get(i);
                int movieB = movies.get(j);

                // Format : "movieA,movieB" avec movieA < movieB (toujours)
                outKey.set(movieA + "," + movieB);
                context.write(outKey, ONE);
            }
        }

        context.getCounter("MovieLens", "UTILISATEURS_TRAITES").increment(1);
    }
}
