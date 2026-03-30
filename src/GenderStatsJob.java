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
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class GenderStatsJob {

    public static class GenderMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Map<Integer, String> userGenderMap = new HashMap<>();
        private final Map<Integer, String> movieTitleMap = new HashMap<>();

        private final Text outKey = new Text();
        private final Text outValue = new Text();

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles == null || cacheFiles.length == 0) {
                throw new IOException("Required cache files not found");
            }

            Configuration conf = context.getConfiguration();
            FileSystem fs = FileSystem.get(conf);

            for (URI uri : cacheFiles) {
                Path path = new Path(uri.getPath());
                String fileName = path.getName();

                if (fileName.equals("users.txt")) {
                    try (BufferedReader br = new BufferedReader(new InputStreamReader(fs.open(path)))) {
                        String line;
                        while ((line = br.readLine()) != null) {
                            String[] parts = line.split(",");
                            if (parts.length < 5) {
                                continue;
                            }

                            try {
                                int userId = Integer.parseInt(parts[0].trim());
                                String gender = parts[1].trim();
                                userGenderMap.put(userId, gender);
                            } catch (NumberFormatException e) {
                                // bỏ qua dòng lỗi
                            }
                        }
                    }
                } else if (fileName.equals("movies.txt")) {
                    try (BufferedReader br = new BufferedReader(new InputStreamReader(fs.open(path)))) {
                        String line;
                        while ((line = br.readLine()) != null) {
                            String[] parts = line.split(",", 3);
                            if (parts.length < 3) {
                                continue;
                            }

                            try {
                                int movieId = Integer.parseInt(parts[0].trim());
                                String movieTitle = parts[1].trim();
                                movieTitleMap.put(movieId, movieTitle);
                            } catch (NumberFormatException e) {
                                // bỏ qua dòng lỗi
                            }
                        }
                    }
                }
            }
        }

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
                int userId = Integer.parseInt(parts[0].trim());
                int movieId = Integer.parseInt(parts[1].trim());
                double rating = Double.parseDouble(parts[2].trim());

                String gender = userGenderMap.get(userId);
                String movieTitle = movieTitleMap.get(movieId);

                if (gender == null || movieTitle == null) {
                    return;
                }

                outKey.set(movieTitle);
                outValue.set(gender + "=" + rating);
                context.write(outKey, outValue);

            } catch (NumberFormatException e) {
                // bỏ qua dòng lỗi
            }
        }
    }

    public static class GenderReducer extends Reducer<Text, Text, Text, NullWritable> {
        private final DecimalFormat df = new DecimalFormat("0.00");

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            double maleSum = 0.0;
            int maleCount = 0;
            double femaleSum = 0.0;
            int femaleCount = 0;

            for (Text val : values) {
                String s = val.toString();
                String[] parts = s.split("=");
                if (parts.length != 2) {
                    continue;
                }

                String gender = parts[0].trim();
                double rating;

                try {
                    rating = Double.parseDouble(parts[1].trim());
                } catch (NumberFormatException e) {
                    continue;
                }

                if (gender.equals("M")) {
                    maleSum += rating;
                    maleCount++;
                } else if (gender.equals("F")) {
                    femaleSum += rating;
                    femaleCount++;
                }
            }

            String maleAvg = (maleCount > 0) ? df.format(maleSum / maleCount) : "N/A";
            String femaleAvg = (femaleCount > 0) ? df.format(femaleSum / femaleCount) : "N/A";

            String outputLine = key.toString() + "\tMale_Avg: " + maleAvg + ", Female_Avg: " + femaleAvg;
            context.write(new Text(outputLine), NullWritable.get());
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 4) {
            System.err.println("Usage: GenderStatsJob <ratings_input_dir> <users_file> <movies_file> <output_dir>");
            System.exit(1);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Gender-based Movie Ratings");

        job.setJarByClass(GenderStatsJob.class);

        job.setMapperClass(GenderMapper.class);
        job.setReducerClass(GenderReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);

        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[3]));

        job.addCacheFile(new URI(args[1]));
        job.addCacheFile(new URI(args[2]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
