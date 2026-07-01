package ma.uemf.bigdata.mapreduce.job2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileStatus;
import java.io.BufferedReader;
import java.io.InputStreamReader;

/**
 * Script de consultation — Tache 4
 * Personne B
 *
 * Affiche le Top-N films recommandes pour un utilisateur donne
 *
 * Usage :
 *   hadoop jar projet4-personneB.jar \
 *     ma.uemf.bigdata.mapreduce.job2.TopNConsultation \
 *     <output_job2> <userId> <N>
 *
 * Exemple :
 *   hadoop jar projet4-personneB.jar \
 *     ma.uemf.bigdata.mapreduce.job2.TopNConsultation \
 *     /movielens/output/job2_v2 1 5
 */
public class TopNConsultation {

    public static void main(String[] args) throws Exception {

        if (args.length < 3) {
            System.err.println("Usage : TopNConsultation <output_job2> <userId> <N>");
            System.err.println("Exemple : TopNConsultation /movielens/output/job2_v2 1 5");
            System.exit(1);
        }

        String outputPath = args[0];
        String userId     = args[1];
        int topN          = Integer.parseInt(args[2]);

        Configuration conf = new Configuration();
        FileSystem hdfs    = FileSystem.get(conf);
        Path output        = new Path(outputPath);

        System.out.println("============================================================");
        System.out.println("[Consultation] Top-" + topN + " films recommandes pour utilisateur : " + userId);
        System.out.println("============================================================");

        boolean found = false;

        FileStatus[] files = hdfs.listStatus(output);
        for (FileStatus file : files) {
            if (file.getPath().getName().startsWith("part-r-")) {
                BufferedReader reader = new BufferedReader(
                        new InputStreamReader(hdfs.open(file.getPath()))
                );

                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split("\t");
                    if (parts.length != 2) continue;

                    if (parts[0].trim().equals(userId)) {
                        found = true;
                        String[] recommendations = parts[1].split("\\|");

                        System.out.println("Utilisateur ID : " + userId);
                        System.out.println("Films recommandes non vus :");
                        System.out.println("------------------------------------------------------------");

                        int limit = Math.min(topN, recommendations.length);
                        for (int i = 0; i < limit; i++) {
                            String[] rec = recommendations[i].split(":");
                            if (rec.length == 2) {
                                System.out.printf("  %d. Film ID : %-8s  Score : %s%n",
                                        i + 1, rec[0], rec[1]);
                            }
                        }
                        System.out.println("============================================================");
                        break;
                    }
                }
                reader.close();
                if (found) break;
            }
        }

        if (!found) {
            System.out.println("[Consultation] Utilisateur ID " + userId + " non trouve dans les resultats.");
            System.out.println("  Verifiez que le Job 2 a bien termine.");
        }
    }
}