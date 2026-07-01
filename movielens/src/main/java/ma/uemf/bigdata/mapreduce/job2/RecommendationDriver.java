package ma.uemf.bigdata.mapreduce.job2;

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

public class RecommendationDriver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println(
                    "Usage : RecommendationDriver " +
                            "<input_cooccurrence> <input_ratings> <output>");
            return 1;
        }

        Path cooccurrencePath = new Path(args[0]);
        Path ratingsPath      = new Path(args[1]);
        Path outputPath       = new Path(args[2]);

        Configuration conf = getConf();
        FileSystem hdfs    = FileSystem.get(conf);

        if (hdfs.exists(outputPath)) {
            hdfs.delete(outputPath, true);
            System.out.println("[Driver] Nettoyage : " + outputPath);
        }

        Job job = Job.getInstance(conf, "Job2 - Score Recommandation Top-N");
        job.setJarByClass(RecommendationDriver.class);

        job.setMapperClass(Job2Mapper.class);
        job.setReducerClass(Job2Reducer.class);
        job.setNumReduceTasks(2);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileInputFormat.setInputDirRecursive(job, true);

        FileInputFormat.addInputPath(job, cooccurrencePath);
        FileInputFormat.addInputPath(job, ratingsPath);

        FileOutputFormat.setOutputPath(job, outputPath);

        job.getConfiguration().set("mapreduce.map.memory.mb", "512");
        job.getConfiguration().set("mapreduce.reduce.memory.mb", "512");

        System.out.println("============================================================");
        System.out.println("[Driver] Lancement Job 2 : Score de recommandation");
        System.out.println("  Co-occurrence : " + cooccurrencePath);
        System.out.println("  Ratings       : " + ratingsPath);
        System.out.println("  Sortie        : " + outputPath);
        System.out.println("============================================================");

        boolean success = job.waitForCompletion(true);
        if (success) {
            System.out.println("[Driver] Job 2 termine avec succes !");
            System.out.println("  Resultats -> " + outputPath);
        }
        return success ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(
                new Configuration(), new RecommendationDriver(), args);
        System.exit(exitCode);
    }
}
