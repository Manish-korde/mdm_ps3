import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class ProductStateCount {
    public static class CountMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable ONE = new LongWritable(1);
        private static final String SEP = Character.toString((char) 31);
        private final Text compositeKey = new Text();

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] fields = value.toString().split("\t", -1);
            if (fields.length >= 2) {
                String product = fields[0].trim();
                String state = fields[1].trim();
                if (!product.isEmpty() && !state.isEmpty()) {
                    compositeKey.set(product + SEP + state);
                    context.write(compositeKey, ONE);
                    context.getCounter("CFPB", "VALID_PRODUCT_STATE_ROWS").increment(1);
                } else {
                    context.getCounter("CFPB", "EMPTY_PRODUCT_STATE_ROWS").increment(1);
                }
            } else {
                context.getCounter("CFPB", "MALFORMED_PRODUCT_STATE_ROWS").increment(1);
            }
        }
    }

    public static class SumReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        private final LongWritable outSum = new LongWritable();

        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long total = 0L;
            for (LongWritable value : values) {
                total += value.get();
            }
            outSum.set(total);
            context.write(key, outSum);
        }
    }

    public static class ProductPartitioner extends Partitioner<Text, LongWritable> {
        @Override
        public int getPartition(Text key, LongWritable value, int partitions) {
            if (partitions <= 1) {
                return 0;
            }
            String text = key.toString();
            int separator = text.indexOf((char) 31);
            String product = separator >= 0 ? text.substring(0, separator) : text;
            return (product.hashCode() & Integer.MAX_VALUE) % partitions;
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "CFPB complaints by product and state");
        job.setJarByClass(ProductStateCount.class);
        job.setMapperClass(CountMapper.class);
        job.setCombinerClass(SumReducer.class);
        job.setPartitionerClass(ProductPartitioner.class);
        job.setReducerClass(SumReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        job.setNumReduceTasks(2);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
