package ma.uemf.bigdata.mapreduce.job1;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Job 1 — Étape B (Mapper)
 * Projet 4 — Personne A
 *
 * Rôle : Mapper identité — relit la sortie de Job 1a et réémet
 *        chaque paire pour que le Combiner agrège localement
 *        avant le shuffle (réduction du trafic réseau).
 *
 * Entrée  : Text "MovieA,MovieB\t1"
 * Sortie  : Text("MovieA,MovieB")  →  IntWritable(count)
 */
public class Job1bMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private final Text        outKey   = new Text();
    private final IntWritable outValue = new IntWritable();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();
        if (line.isEmpty()) return;

        String[] parts = line.split("\t", 2);
        if (parts.length != 2) {
            context.getCounter("CoOccurrence", "LIGNES_INVALIDES").increment(1);
            return;
        }

        try {
            String pairKey = parts[0];       // "MovieA,MovieB"
            int    count   = Integer.parseInt(parts[1].trim());

            // Validation du format de la clé "A,B"
            String[] pair = pairKey.split(",", 2);
            if (pair.length != 2) return;
            Integer.parseInt(pair[0].trim());
            Integer.parseInt(pair[1].trim());

            outKey.set(pairKey);
            outValue.set(count);
            context.write(outKey, outValue);

        } catch (NumberFormatException e) {
            context.getCounter("CoOccurrence", "FORMAT_INVALIDE").increment(1);
        }
    }
}
