package ma.uemf.bigdata.mapreduce.job1;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Driver principal — Matrice de co-occurrence (Job 1a + Job 1b)
 * Projet 4 — Personne A
 *
 * Enchaîne deux jobs MapReduce sous YARN :
 *   Job 1a : Groupement des films par utilisateur → génération des paires (A,B)
 *   Job 1b : Agrégation des paires avec Combiner → matrice de co-occurrence finale
 *
 * Le Job 1b ne démarre QUE si Job 1a s'est terminé avec succès
 * (gestion des dépendances YARN via waitForCompletion).
 * * Partitioner personnalisé — Job 1b (Matrice de co-occurrence)
 * Projet 4 — Personne A
 *
 * Objectif : Garantir que toutes les paires partageant le même MovieA
 * arrivent au même Reducer, ce qui :
 *   1. Regroupe les lignes de co-occurrence d'un film source ensemble
 *   2. Équilibre la charge entre Reducers (distribution par ID numérique)
 *   3. Facilite les lectures localisées lors du Job 2 (toutes les paires
 *      d'un film pivot sont dans un seul fichier de sortie)
 *
 * Logique de partitionnement :
 *   Clé = "MovieA,MovieB"  →  partition = (MovieA % numPartitions)
 *
 * Sans ce Partitioner, Hadoop utilise un hash(clé_entière) qui distribue
 * aléatoirement les paires → les paires d'un même MovieA peuvent se
 * retrouver sur des Reducers différents, fragmentant inutilement la matrice.
 *
 * Exemple avec 4 Reducers :
 *   Clé "1,2858"   → MovieA=1    → partition 1 % 4 = 1
 *   Clé "1,260"    → MovieA=1    → partition 1 % 4 = 1  (même Reducer ✓)
 *   Clé "260,1196" → MovieA=260  → partition 260 % 4 = 0
 *   Clé "318,2858" → MovieA=318  → partition 318 % 4 = 2
 *
 *
 * Usage :
 *   hadoop jar movielens-projet4.jar \
 *     ma.uemf.bigdata.mapreduce.job1.CoOccurrenceDriver \
 *     <input_ratings> <intermediate_output> <final_output>
 *
 * Exemple :
 *   hadoop jar movielens-projet4.jar \
 *     ma.uemf.bigdata.mapreduce.job1.CoOccurrenceDriver \
 *     /movielens/ratings \
 *     /movielens/output/job1a_grouped \
 *     /movielens/output/job1b_cooccurrence
 */
public class CoOccurrenceDriver extends Configured implements Tool {

    // ── Configuration YARN ────────────────────────────────────────────────────
    private static final String MAP_MEMORY_MB    = "1024";
    private static final String REDUCE_MEMORY_MB = "2048"; // plus de mémoire pour stocker les paires
    private static final int    NUM_REDUCERS_1A  = 4;      // parallélisme du groupement
    private static final int    NUM_REDUCERS_1B  = 4;      // parallélisme de l'agrégation

    // ── Construction du Job 1a ────────────────────────────────────────────────

    private Job buildJob1a(Configuration conf, Path input, Path output)
            throws Exception {

        Job job = Job.getInstance(conf, "Job1a - Groupement films par utilisateur");
        job.setJarByClass(CoOccurrenceDriver.class);

        // Classes MapReduce
        job.setMapperClass(Job1aMapper.class);
        job.setReducerClass(Job1aReducer.class);
        job.setNumReduceTasks(NUM_REDUCERS_1A);

        // Types des clés/valeurs de sortie du Mapper
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        // Types des clés/valeurs de sortie du Reducer
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        // Formats d'entrée/sortie
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileInputFormat.setInputDirRecursive(job, true);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        // Paramètres YARN
        job.getConfiguration().set("mapreduce.map.memory.mb",    MAP_MEMORY_MB);
        job.getConfiguration().set("mapreduce.reduce.memory.mb", REDUCE_MEMORY_MB);
        job.getConfiguration().set("mapreduce.map.output.compress", "true");
        job.getConfiguration().set(
                "mapreduce.map.output.compress.codec",
                "org.apache.hadoop.io.compress.SnappyCodec");

        return job;
    }

    // ── Construction du Job 1b ────────────────────────────────────────────────

    private Job buildJob1b(Configuration conf, Path input, Path output)
            throws Exception {

        Job job = Job.getInstance(conf, "Job1b - Matrice co-occurrence (Combiner)");
        job.setJarByClass(CoOccurrenceDriver.class);

        // Classes MapReduce — le Combiner agrège localement avant le shuffle
        job.setMapperClass(Job1bMapper.class);
        job.setCombinerClass(Job1bCombiner.class);         // ← Réduction du shuffle
        job.setPartitionerClass(CoOccurrencePartitioner.class); // ← Regroupement par MovieA
        job.setReducerClass(Job1bReducer.class);
        job.setNumReduceTasks(NUM_REDUCERS_1B);

        // Types
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileInputFormat.setInputDirRecursive(job, true);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        // Paramètres YARN
        job.getConfiguration().set("mapreduce.map.memory.mb",    MAP_MEMORY_MB);
        job.getConfiguration().set("mapreduce.reduce.memory.mb", REDUCE_MEMORY_MB);
        job.getConfiguration().set("mapreduce.map.output.compress", "true");

        return job;
    }

    // ── Point d'entrée principal ──────────────────────────────────────────────

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage : CoOccurrenceDriver <input> <intermediate> <output>");
            System.err.println("  <input>        : répertoire HDFS des ratings");
            System.err.println("  <intermediate> : sortie intermédiaire Job 1a");
            System.err.println("  <output>       : sortie finale matrice co-occurrence");
            return 1;
        }

        Path inputPath        = new Path(args[0]);
        Path intermediatePath = new Path(args[1]);
        Path outputPath       = new Path(args[2]);

        Configuration conf = getConf();
        FileSystem hdfs    = FileSystem.get(conf);

        // Nettoyage des sorties précédentes
        if (hdfs.exists(intermediatePath)) {
            hdfs.delete(intermediatePath, true);
            System.out.println("[Driver] Nettoyage : " + intermediatePath);
        }
        if (hdfs.exists(outputPath)) {
            hdfs.delete(outputPath, true);
            System.out.println("[Driver] Nettoyage : " + outputPath);
        }

        // ── Lancement Job 1a ─────────────────────────────────────────────────
        System.out.println("=".repeat(60));
        System.out.println("[Driver] Lancement Job 1a : Groupement films/utilisateur");
        System.out.println("  Entrée  : " + inputPath);
        System.out.println("  Sortie  : " + intermediatePath);
        System.out.println("=".repeat(60));

        long startJob1a = System.currentTimeMillis();
        Job job1a = buildJob1a(conf, inputPath, intermediatePath);
        boolean job1aOk = job1a.waitForCompletion(true);

        if (!job1aOk) {
            System.err.println("[Driver] ECHEC du Job 1a — arrêt du pipeline.");
            return 1;
        }
        long durationJob1a = (System.currentTimeMillis() - startJob1a) / 1000;
        System.out.printf("[Driver] Job 1a terminé en %ds ✓%n", durationJob1a);

        // ── Lancement Job 1b (démarre APRÈS la fin réussie du Job 1a) ────────
        System.out.println("=".repeat(60));
        System.out.println("[Driver] Lancement Job 1b : Matrice co-occurrence + Combiner");
        System.out.println("  Entrée  : " + intermediatePath);
        System.out.println("  Sortie  : " + outputPath);
        System.out.println("=".repeat(60));

        long startJob1b = System.currentTimeMillis();
        Job job1b = buildJob1b(conf, intermediatePath, outputPath);
        boolean job1bOk = job1b.waitForCompletion(true);

        if (!job1bOk) {
            System.err.println("[Driver] ECHEC du Job 1b.");
            return 1;
        }
        long durationJob1b = (System.currentTimeMillis() - startJob1b) / 1000;
        System.out.printf("[Driver] Job 1b terminé en %ds ✓%n", durationJob1b);

        System.out.println("=".repeat(60));
        System.out.println("[Driver] Pipeline Job 1 terminé avec succès ✓");
        System.out.println("  Matrice de co-occurrence → " + outputPath);
        System.out.println("  (Utilisée par Personne B pour le Job 2)");
        System.out.println("=".repeat(60));

        return 0;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new CoOccurrenceDriver(), args);
        System.exit(exitCode);
    }
}