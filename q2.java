import java.io.IOException;
import java.util.HashSet;
import java.util.Locale;
import java.util.TreeSet;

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

public class q2 {

    // ---------------------
    // Helpers
    // ---------------------

    // Lowercase; normalize dashes to spaces
    private static String normalize(String s) {
        if (s == null) return "";
        s = s.toLowerCase(Locale.ROOT);
        s = s.replace('—', ' ').replace('–', ' ').replace('-', ' ');

        return s;
    }

    // Keep only alphabetic tokens (ignore numbers/dates/etc.)
    private static boolean isWord(String w) {
        if (w == null || w.isEmpty()) return false;
        for (int i = 0; i < w.length(); i++) {
            char c = w.charAt(i);
            if (c < 'a' || c > 'z') return false;
        }
        return true;
    }

    // ---------------------
    // Q2A: word -> list of line numbers (unique, sorted)
    // Input format: CSV where the first field is a line number, e.g.
    //   0,Evangeline,Taylor,3396 Rogers Street,...
    // We take the integer before the first comma as the "line number"
    // tokenize the rest into words; numbers/dates are ignored.
    // ---------------------
    public static class MapA extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String raw = value.toString().trim();
            if (raw.isEmpty()) return;

            // Find first comma: split "lineNumber,rest"
            int comma = raw.indexOf(',');
            if (comma < 0) return; // skip malformed lines

            String lineNum = raw.substring(0, comma).trim();
            if (lineNum.isEmpty()) return;
            // sanity check: ensure it looks like a number
            for (int i = 0; i < lineNum.length(); i++) {
                if (!Character.isDigit(lineNum.charAt(i))) return; // skip if not digits
            }

            String rest = raw.substring(comma + 1);
            rest = normalize(rest);

            // Split on non-letters. This drops numbers/dates automatically.
            String[] tokens = rest.split("[^a-z]+");

            // De-dup words within the same line
            HashSet<String> seen = new HashSet<>();
            for (String w : tokens) {
                if (!isWord(w)) continue;
                if (!seen.add(w)) continue;   // only once per line
                outKey.set(w);
                outVal.set(lineNum);
                ctx.write(outKey, outVal);
            }
        }
    }

    public static class ReduceA extends Reducer<Text, Text, Text, Text> {
        private final Text outVal = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            // gather unique line numbers; sort them
            TreeSet<Long> lines = new TreeSet<>();
            for (Text t : values) {
                String s = t.toString();
                try {
                    lines.add(Long.parseLong(s));
                } catch (NumberFormatException ignore) { /* skip */ }
            }

            // format: "l1, l2, l3"
            StringBuilder sb = new StringBuilder();
            boolean first = true;
            for (Long ln : lines) {
                if (!first) sb.append(", ");
                sb.append(ln);
                first = false;
            }
            outVal.set(sb.toString());
            ctx.write(key, outVal);
        }
    }

    // ---------------------
    // Q2B: read Q2A output and count line occurrences per word
    // Input lines look like:  word<TAB>1769, 2759, 6617
    // Output:                 word<TAB>countOfLineNumbers
    // ---------------------
    public static class MapB extends Mapper<LongWritable, Text, Text, IntWritable> {
        private final Text outKey = new Text();
        private final IntWritable outVal = new IntWritable();

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString();
            if (line.isEmpty()) return;

            int tab = line.indexOf('\t');
            if (tab < 0) return; // skip malformed
            String word = line.substring(0, tab).trim();
            String list = line.substring(tab + 1).trim(); // "n1, n2, n3"

            if (word.isEmpty() || list.isEmpty()) return;

            // Count comma-separated numbers (defensively ignore empties)
            String[] parts = list.split("\\s*,\\s*");
            int count = 0;
            for (String p : parts) {
                if (!p.isEmpty()) {
                    // accept only digits
                    boolean allDigits = true;
                    for (int i = 0; i < p.length(); i++) {
                        if (!Character.isDigit(p.charAt(i))) { allDigits = false; break; }
                    }
                    if (allDigits) count++;
                }
            }

            outKey.set(word);
            outVal.set(count);
            ctx.write(outKey, outVal);
        }
    }

    public static class ReduceB extends Reducer<Text, IntWritable, Text, IntWritable> {
        private final IntWritable outVal = new IntWritable();

        @Override
        protected void reduce(Text key, Iterable<IntWritable> values, Context ctx) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : values) sum += v.get();
            outVal.set(sum);
            ctx.write(key, outVal);
        }
    }

    // ---------------------
    // Driver
    // part: A  or  B
    // ---------------------
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();

        if (otherArgs.length != 3) {
            System.err.println("Usage: Q2Analysis <in> <out> <part>");
            System.err.println("part: A or B  (A builds word->lineNumbers, B reads A's output and counts line occurrences)");
            System.exit(2);
        }

        String in = otherArgs[0];
        String out = otherArgs[1];
        String part = otherArgs[2];

        Job job = Job.getInstance(conf, "Q2 Part " + part);
        job.setJarByClass(q2.class);
        job.setNumReduceTasks(1);

        if (part.equalsIgnoreCase("A")) {
            job.setMapperClass(MapA.class);
            job.setReducerClass(ReduceA.class);

            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(Text.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(Text.class);

        } else if (part.equalsIgnoreCase("B")) {
            job.setMapperClass(MapB.class);
            job.setReducerClass(ReduceB.class);

            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(IntWritable.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(IntWritable.class);

        } else {
            System.err.println("Unknown part: " + part + ". Must be A or B.");
            System.exit(2);
        }

        FileInputFormat.addInputPath(job, new Path(in));
        FileOutputFormat.setOutputPath(job, new Path(out));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
