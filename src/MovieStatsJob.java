import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.IOException;
import java.net.URI;
import java.text.DecimalFormat;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class MovieStatsJob {

    public static class RatingMapper extends Mapper<LongWritable, Text, IntWritable, DoubleWritable> {
        private final IntWritable movieIdOut = new IntWritable();
        private final DoubleWritable ratingOut = new DoubleWritable();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }

            String[] parts = line.split(",");
            if (parts.length < 4) {
                return;
            }

            try {
                int movieId = Integer.parseInt(parts[1].trim());
                double rating = Double.parseDouble(parts[2].trim());

                movieIdOut.set(movieId);
                ratingOut.set(rating);
                context.write(movieIdOut, ratingOut);
            } catch (NumberFormatException e) {
                // bỏ qua dòng lỗi
            }
        }
    }

    public static class MovieStatsReducer extends Reducer<IntWritable, DoubleWritable, Text, NullWritable> {
        private final Map<Integer, String> movieMap = new HashMap<>();
        private final DecimalFormat df = new DecimalFormat("0.00");

        private String maxMovie = null;
        private double maxRating = -1.0;

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles == null || cacheFiles.length == 0) {
                throw new IOException("movies.txt not found in DistributedCache");
            }

            Configuration conf = context.getConfiguration();
            FileSystem fs = FileSystem.get(conf);

            for (URI uri : cacheFiles) {
                Path path = new Path(uri.getPath());
                if (!path.getName().equals("movies.txt")) {
                    continue;
                }

                try (BufferedReader br = new BufferedReader(new InputStreamReader(fs.open(path)))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        String[] parts = line.split(",", 3);
                        if (parts.length < 3) {
                            continue;
                        }

                        try {
                            int movieId = Integer.parseInt(parts[0].trim());
                            String title = parts[1].trim();
                            movieMap.put(movieId, title);
                        } catch (NumberFormatException e) {
                            // bỏ qua dòng lỗi
                        }
                    }
                }
            }
        }

        @Override
        protected void reduce(IntWritable key, Iterable<DoubleWritable> values, Context context)
                throws IOException, InterruptedException {

            double sum = 0.0;
            int count = 0;

            for (DoubleWritable val : values) {
                sum += val.get();
                count++;
            }

            double avg = sum / count;
            String movieTitle = movieMap.getOrDefault(key.get(), "Unknown Movie (" + key.get() + ")");

            String outputLine = movieTitle + "\tAverageRating: " + df.format(avg)
                    + " (TotalRatings: " + count + ")";
            context.write(new Text(outputLine), NullWritable.get());

            if (count >= 5 && avg > maxRating) {
                maxRating = avg;
                maxMovie = movieTitle;
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            if (maxMovie != null) {
                String finalLine = maxMovie + " is the highest rated movie with an average rating of "
                        + df.format(maxRating)
                        + " among movies with at least 5 ratings.";
                context.write(new Text(finalLine), NullWritable.get());
            } else {
                context.write(new Text("No movie has at least 5 ratings."), NullWritable.get());
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: MovieStatsJob <ratings_input_dir> <movies_file> <output_dir>");
            System.exit(1);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Movie Average Rating and Total Ratings");

        job.setJarByClass(MovieStatsJob.class);

        job.setMapperClass(RatingMapper.class);
        job.setReducerClass(MovieStatsReducer.class);

        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(DoubleWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);

        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[2]));

        job.addCacheFile(new URI(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
