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

public class AgeGroupStatsJob {

    public static class AgeGroupMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Map<Integer, Integer> userAgeMap = new HashMap<>();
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
                                int age = Integer.parseInt(parts[2].trim());
                                userAgeMap.put(userId, age);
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

        private String getAgeGroup(int age) {
            if (age <= 18) {
                return "0-18";
            } else if (age <= 35) {
                return "18-35";
            } else if (age <= 50) {
                return "35-50";
            } else {
                return "50+";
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

                Integer age = userAgeMap.get(userId);
                String movieTitle = movieTitleMap.get(movieId);

                if (age == null || movieTitle == null) {
                    return;
                }

                String ageGroup = getAgeGroup(age);

                outKey.set(movieTitle);
                outValue.set(ageGroup + "=" + rating);
                context.write(outKey, outValue);

            } catch (NumberFormatException e) {
                // bỏ qua dòng lỗi
            }
        }
    }

    public static class AgeGroupReducer extends Reducer<Text, Text, Text, NullWritable> {
        private final DecimalFormat df = new DecimalFormat("0.00");

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            double sum0_18 = 0.0;
            int count0_18 = 0;

            double sum18_35 = 0.0;
            int count18_35 = 0;

            double sum35_50 = 0.0;
            int count35_50 = 0;

            double sum50Plus = 0.0;
            int count50Plus = 0;

            for (Text val : values) {
                String s = val.toString();
                String[] parts = s.split("=");
                if (parts.length != 2) {
                    continue;
                }

                String ageGroup = parts[0].trim();
                double rating;

                try {
                    rating = Double.parseDouble(parts[1].trim());
                } catch (NumberFormatException e) {
                    continue;
                }

                switch (ageGroup) {
                    case "0-18":
                        sum0_18 += rating;
                        count0_18++;
                        break;
                    case "18-35":
                        sum18_35 += rating;
                        count18_35++;
                        break;
                    case "35-50":
                        sum35_50 += rating;
                        count35_50++;
                        break;
                    case "50+":
                        sum50Plus += rating;
                        count50Plus++;
                        break;
                    default:
                        break;
                }
            }

            String avg0_18 = (count0_18 > 0) ? df.format(sum0_18 / count0_18) : "N/A";
            String avg18_35 = (count18_35 > 0) ? df.format(sum18_35 / count18_35) : "N/A";
            String avg35_50 = (count35_50 > 0) ? df.format(sum35_50 / count35_50) : "N/A";
            String avg50Plus = (count50Plus > 0) ? df.format(sum50Plus / count50Plus) : "N/A";

            String outputLine = key.toString()
                    + "\t[0-18: " + avg0_18
                    + ", 18-35: " + avg18_35
                    + ", 35-50: " + avg35_50
                    + ", 50+: " + avg50Plus + "]";

            context.write(new Text(outputLine), NullWritable.get());
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 4) {
            System.err.println("Usage: AgeGroupStatsJob <ratings_input_dir> <users_file> <movies_file> <output_dir>");
            System.exit(1);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Age Group Movie Ratings");

        job.setJarByClass(AgeGroupStatsJob.class);

        job.setMapperClass(AgeGroupMapper.class);
        job.setReducerClass(AgeGroupReducer.class);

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
