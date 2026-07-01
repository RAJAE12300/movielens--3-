package ma.uemf.bigdata.mapreduce.job1;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * Job 1 — Étape A (Mapper)
 * Projet 4 — Personne A
 *
 * Rôle : Lire ratings.dat et émettre (UserID, MovieID) afin que le Reducer
 *        puisse collecter tous les films notés par chaque utilisateur.
 *
 * Entrée  : LongWritable offset, Text "UserID::MovieID::Rating::Timestamp"
 * Sortie  : Text(UserID)  →  Text(MovieID)
 */
public class Job1aMapper extends Mapper<LongWritable, Text, Text, Text> {

    private final Text outKey   = new Text();
    private final Text outValue = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();
        if (line.isEmpty()) return;

        String[] parts = line.split("::");
        if (parts.length != 4) {
            context.getCounter("MovieLens", "LIGNES_MALFORMEES").increment(1);
            return;
        }

        try {
            Integer.parseInt(parts[0]);   // validation UserID
            Integer.parseInt(parts[1]);   // validation MovieID
            Float.parseFloat(parts[2]);   // validation Rating
            Long.parseLong(parts[3]);     // validation Timestamp

            outKey.set(parts[0]);         // clé   = UserID
            outValue.set(parts[1]);       // valeur = MovieID

            // Le shuffle regroupera tous les MovieIDs du même UserID
            context.write(outKey, outValue);

        } catch (NumberFormatException e) {
            context.getCounter("MovieLens", "VALEURS_INVALIDES").increment(1);
        }
    }
}
