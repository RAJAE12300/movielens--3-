package ma.uemf.bigdata.mapreduce.job2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.util.ToolRunner;

public class PipelineDriver {

    public static void main(String[] args) throws Exception {

        if (args.length < 3) {
            System.err.println("Usage : PipelineDriver <input_cooccurrence> <input_ratings> <output_recommendations>");
            System.exit(1);
        }

        String inputCooccurrence    = args[0];
        String inputRatings         = args[1];
        String outputRecommendation = args[2];

        Configuration conf = new Configuration();
        FileSystem hdfs    = FileSystem.get(conf);

        Path job1Output = new Path(inputCooccurrence);

        System.out.println("============================================================");
        System.out.println("[Pipeline] Verification sortie Job 1...");
        System.out.println("  Chemin attendu : " + inputCooccurrence);
        System.out.println("============================================================");

        if (!hdfs.exists(job1Output)) {
            System.err.println("[Pipeline] ERREUR : La sortie du Job 1 est introuvable !");
            System.err.println("  Lancez d'abord le Job 1 (CoOccurrenceDriver).");
            System.exit(1);
        }

        System.out.println("[Pipeline] Sortie Job 1 trouvee ✓");
        System.out.println("[Pipeline] Lancement Job 2...");
        System.out.println("============================================================");

        int exitCode = ToolRunner.run(
                conf,
                new RecommendationDriver(),
                new String[]{inputCooccurrence, inputRatings, outputRecommendation}
        );

        if (exitCode == 0) {
            System.out.println("============================================================");
            System.out.println("[Pipeline] Pipeline termine avec succes !");
            System.out.println("  Job 1 -> Job 2 : OK");
            System.out.println("  Resultats -> " + outputRecommendation);
            System.out.println("============================================================");
        } else {
            System.err.println("[Pipeline] ECHEC du Job 2 !");
        }

        System.exit(exitCode);
    }
}