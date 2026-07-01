package ma.uemf.bigdata.mapreduce.job3;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.net.URI;

/**
 * Driver — Job 3 (Bonus) : Top films par genre
 * Projet 4 — Personne A
 *
 * Distribue movies.dat sur tous les nœuds via le Distributed Cache
 * afin que chaque Mapper puisse effectuer la jointure en mémoire.
 *
 * Usage :
 *   hadoop jar movielens-projet4.jar \
 *     ma.uemf.bigdata.mapreduce.job3.TopGenreDriver \
 *     <ratings_input> <movies_hdfs_path> <output>
 *
 * Exemple :
 *   hadoop jar movielens-projet4.jar \
 *     ma.uemf.bigdata.mapreduce.job3.TopGenreDriver \
 *     /movielens/ratings \
 *     /movielens/movies/movies.dat \
 *     /movielens/output/job3_top_by_genre
 */
public class TopGenreDriver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage : TopGenreDriver <ratings_input> <movies_path> <output>");
            return 1;
        }

        Path ratingsInput = new Path(args[0]);
        String moviesHdfs = args[1];   // chemin HDFS de movies.dat
        Path outputPath   = new Path(args[2]);

        Configuration conf = getConf();
        FileSystem hdfs = FileSystem.get(conf);

        // Nettoyage de la sortie précédente
        if (hdfs.exists(outputPath)) {
            hdfs.delete(outputPath, true);
            System.out.println("[TopGenreDriver] Nettoyage : " + outputPath);
        }

        Job job = Job.getInstance(conf, "Job3 - Top films par genre");
        job.setJarByClass(TopGenreDriver.class);

        // ── Distributed Cache : movies.dat → disponible localement sur chaque nœud
        // Le fragment "#movies.dat" définit le nom local du fichier
        job.addCacheFile(new URI(moviesHdfs + "#movies.dat"));

        // Classes MapReduce
        job.setMapperClass(Job3Mapper.class);
        job.setReducerClass(Job3Reducer.class);
        job.setNumReduceTasks(1);   // 1 Reducer suffit (18 genres max)

        // Types
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Formats
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        FileInputFormat.addInputPath(job, ratingsInput);
        FileOutputFormat.setOutputPath(job, outputPath);

        // Paramètres YARN
        job.getConfiguration().set("mapreduce.map.memory.mb",    "1536"); // marge pour le cache
        job.getConfiguration().set("mapreduce.reduce.memory.mb", "1024");

        System.out.println("=".repeat(60));
        System.out.println("[TopGenreDriver] Lancement Job 3 : Top films par genre");
        System.out.println("  Ratings : " + ratingsInput);
        System.out.println("  movies.dat (cache) : " + moviesHdfs);
        System.out.println("  Sortie  : " + outputPath);
        System.out.println("=".repeat(60));

        long start   = System.currentTimeMillis();
        boolean success = job.waitForCompletion(true);
        long elapsed = (System.currentTimeMillis() - start) / 1000;

        if (success) {
            System.out.printf("[TopGenreDriver] Terminé en %ds ✓  →  %s%n",
                    elapsed, outputPath);
        } else {
            System.err.println("[TopGenreDriver] ECHEC du Job 3.");
        }

        return success ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new TopGenreDriver(), args);
        System.exit(exitCode);
    }
}
