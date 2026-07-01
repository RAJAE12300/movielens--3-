package ma.uemf.bigdata.mapreduce.job2;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import java.io.IOException;

public class Job2Mapper extends Mapper<LongWritable, Text, Text, Text> {
    private final Text outKey   = new Text();
    private final Text outValue = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) return;

        String filePath = ((FileSplit) context.getInputSplit())
                .getPath().toString();
        boolean isRatings = filePath.contains("ratings");

        if (isRatings) {
            // Format ratings.dat : userId::movieId::rating::timestamp
            String[] parts = line.split("::");
            if (parts.length < 3) return;
            String userId  = parts[0].trim();
            String movieId = parts[1].trim();
            String rating  = parts[2].trim();
            outKey.set(userId);
            outValue.set("R:" + movieId + ":" + rating);
            context.write(outKey, outValue);
        } else {
            // Format co-occurrence : "MovieA,MovieB\tcount"
            String[] parts = line.split("\t");
            if (parts.length != 2) return;
            String[] movies = parts[0].split(",");
            if (movies.length != 2) return;
            String movieA = movies[0].trim();
            String movieB = movies[1].trim();
            String count  = parts[1].trim();
            outKey.set(movieA);
            outValue.set("C:" + movieB + ":" + count);
            context.write(outKey, outValue);
            outKey.set(movieB);
            outValue.set("C:" + movieA + ":" + count);
            context.write(outKey, outValue);
        }
    }
}
