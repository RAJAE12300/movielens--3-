package ma.uemf.bigdata.mapreduce.job1;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

public class CoOccurrencePartitioner extends Partitioner<Text, IntWritable> {

    @Override
    public int getPartition(Text key, IntWritable value, int numPartitions) {
        if (numPartitions == 0) {
            return 0;
        }

        try {
            String[] parts = key.toString().split(",");
            int movieA = Integer.parseInt(parts[0].trim());
            return (movieA % numPartitions + numPartitions) % numPartitions;
        } catch (Exception e) {
            return Math.abs(key.hashCode()) % numPartitions;
        }
    }
}