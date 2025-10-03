import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

public class q1 {

    // ---------------------------
    // Common token normalization
    // ---------------------------
    // - Lowercase is handled before split
    // - Strip leading/trailing apostrophes
    // - Skip tokens not starting with a letter
    private static String normalizeToken(String raw) {
        if (raw == null || raw.isEmpty()) return "";
        String w = raw.replaceAll("^'+|'+$", "");
        if (w.isEmpty()) return "";
        if (!Character.isLetter(w.charAt(0))) return "";
        return w;
    }

    // ============================================================
    // Part A: WordCount
    // ============================================================
    public static class MapA extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private final Text outKey = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] toks = value.toString().toLowerCase().split("[^a-z0-9']+");
            for (String t : toks) {
                if (t.isEmpty()) continue;
                String w = normalizeToken(t);
                if (w.isEmpty()) continue;
                outKey.set(w);
                ctx.write(outKey, ONE);
            }
        }
    }

    public static class ReduceA extends Reducer<Text, IntWritable, Text, IntWritable> {
        private final IntWritable out = new IntWritable();

        @Override
        protected void reduce(Text key, Iterable<IntWritable> vals, Context ctx) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : vals) sum += v.get();
            out.set(sum);
            ctx.write(key, out);  // "word<TAB>count"
        }
    }

    // ============================================================
    // Part B: TargetWords (sea, ship, whale)
    // ============================================================
    public static class MapB extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable ONE = new IntWritable(1);
        private final Text outKey = new Text();
        private static final Set<String> TARGETS =
                new HashSet<>(Arrays.asList("sea", "ship", "whale"));

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] toks = value.toString().toLowerCase().split("[^a-z0-9']+");
            for (String t : toks) {
                if (t.isEmpty()) continue;
                String w = normalizeToken(t);
                if (w.isEmpty()) continue;
                if (TARGETS.contains(w)) {
                    outKey.set(w);
                    ctx.write(outKey, ONE);
                }
            }
        }
    }

    public static class ReduceB extends Reducer<Text, IntWritable, Text, IntWritable> {
        private final IntWritable out = new IntWritable();

        @Override
        protected void reduce(Text key, Iterable<IntWritable> vals, Context ctx) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : vals) sum += v.get();
            out.set(sum);
            ctx.write(key, out);  // "word<TAB>count"
        }
    }

    // ============================================================
    // Part C: Unique words by pattern (length, firstChar)
    // Key = "len,firstChar", Value = word; Reducer counts unique words
    // ============================================================
    public static class MapC extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] toks = value.toString().toLowerCase().split("[^a-z0-9']+");
            for (String t : toks) {
                if (t.isEmpty()) continue;
                String w = normalizeToken(t);
                if (w.isEmpty()) continue;

                int len = w.length();
                char first = w.charAt(0);

                outKey.set(len + "," + first); // e.g., "10,a"
                outVal.set(w);                 // pass the word for de-dup later
                ctx.write(outKey, outVal);
            }
        }
    }

    public static class ReduceC extends Reducer<Text, Text, Text, IntWritable> {
        private final IntWritable out = new IntWritable();

        @Override
        protected void reduce(Text key, Iterable<Text> vals, Context ctx) throws IOException, InterruptedException {
            Set<String> uniq = new HashSet<>();
            for (Text v : vals) uniq.add(v.toString());
            out.set(uniq.size());
            ctx.write(key, out);  // "len,firstChar<TAB>uniqueCount"
        }
    }

    // ============================================================
    // Driver (selects A/B/C by arg3)
    // ============================================================
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();

        if (otherArgs.length != 3) {
            System.err.println("Usage: Q1Analysis <in> <out> <part>");
            System.err.println("part: A (WordCount), B (TargetWords), or C (Pattern)");
            System.exit(2);
        }

        String in = otherArgs[0];
        String out = otherArgs[1];
        String part = otherArgs[2];

        Job job = Job.getInstance(conf, "Q1 Part " + part);
        job.setJarByClass(q1.class);
        job.setNumReduceTasks(1); // single output file per run

        if (part.equalsIgnoreCase("A")) {
            job.setMapperClass(MapA.class);
            job.setReducerClass(ReduceA.class);

            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(IntWritable.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(IntWritable.class);

        } else if (part.equalsIgnoreCase("B")) {
            job.setMapperClass(MapB.class);
            job.setReducerClass(ReduceB.class);

            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(IntWritable.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(IntWritable.class);

        } else if (part.equalsIgnoreCase("C")) {
            job.setMapperClass(MapC.class);
            job.setReducerClass(ReduceC.class);

            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(Text.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(IntWritable.class);

        } else {
            System.err.println("Unknown part: " + part + ". Must be A, B, or C.");
            System.exit(2);
            return;
        }

        FileInputFormat.addInputPath(job, new Path(in));
        FileOutputFormat.setOutputPath(job, new Path(out));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
