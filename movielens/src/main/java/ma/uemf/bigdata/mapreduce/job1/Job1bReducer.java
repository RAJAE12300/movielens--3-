package ma.uemf.bigdata.mapreduce.job1;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * Job 1 — Étape B (Reducer) — Matrice de co-occurrence FINALE
 * Projet 4 — Personne A
 *
 * Rôle : Sommer tous les comptes partiels (après Combiner) pour obtenir
 *        le nombre total d'utilisateurs ayant noté les deux films.
 *        Le résultat est la matrice de co-occurrence complète.
 *
 *        Score élevé ↔ les deux films sont souvent vus ensemble
 *                    ↔ forte similarité (item-based Collaborative Filtering)
 *
 * Entrée  : Text("MovieA,MovieB")  →  Iterable<IntWritable>(sommes partielles)
 * Sortie  : Text("MovieA,MovieB")  →  IntWritable(co_occurrence_totale)
 *
 * Exemple de sortie :
 *   1,2150    347
 *   1,2858    289
 *   2,260     412
 */
public class Job1bReducer extends Reducer<Text, IntWritable, Text, IntWritable> {

    private final IntWritable result = new IntWritable();

    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {

        int totalCount = 0;
        for (IntWritable val : values) {
            totalCount += val.get();
        }

        // N'émettre que les paires avec au moins 1 co-occurrence
        if (totalCount > 0) {
            result.set(totalCount);
            context.write(key, result);
            context.getCounter("CoOccurrence", "PAIRES_EMISES").increment(1);
        }
    }
}
