package ma.uemf.bigdata.mapreduce.job1;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * Job 1 — Étape B (Combiner)
 * Projet 4 — Personne A
 *
 * Rôle : Agrégation PARTIELLE et LOCALE sur chaque nœud AVANT le shuffle.
 *        Réduit considérablement le volume de données transférées sur le
 *        réseau, qui est le principal goulot d'étranglement en MapReduce.
 *
 *        Exemple :
 *          Sans Combiner : 500 × (1,2) → 1 envoyés au reducer
 *          Avec Combiner : 1  × (1,2) → 500 envoyé au reducer
 *
 *        Le Combiner est applicable ici car la somme est commutative
 *        et associative (agrégation partielle = agrégation finale).
 *
 * Entrée  : Text("MovieA,MovieB")  →  Iterable<IntWritable>(counts partiels)
 * Sortie  : Text("MovieA,MovieB")  →  IntWritable(somme partielle locale)
 */
public class Job1bCombiner extends Reducer<Text, IntWritable, Text, IntWritable> {

    private final IntWritable result = new IntWritable();

    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {

        int partialSum = 0;
        for (IntWritable val : values) {
            partialSum += val.get();
        }

        result.set(partialSum);
        context.write(key, result);

        // Compteur pour mesurer l'impact du Combiner dans les logs YARN
        context.getCounter("CoOccurrence", "PAIRES_COMBINEES").increment(1);
    }
}
