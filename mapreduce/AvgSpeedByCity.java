import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class AvgSpeedByCity {

    public static class SpeedMapper
            extends Mapper<Object, Text, Text, DoubleWritable> {

        private final Text city = new Text();
        private final DoubleWritable speed = new DoubleWritable();

        private static final DateTimeFormatter FORMATTER =
                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

        @Override
        public void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString().trim();

            // Skip header
            if (line.startsWith("trip_id,")) {
                return;
            }

            String[] fields = line.split(",", -1);

            // Expected:
            // trip_id, driver_id, city, pickup_ts, dropoff_ts,
            // distance_km, fare
            if (fields.length != 7) {
                return;
            }

            try {
                String cityName = fields[2].trim();
                String pickupString = fields[3].trim();
                String dropoffString = fields[4].trim();
                double distance = Double.parseDouble(fields[5].trim());

                LocalDateTime pickup =
                        LocalDateTime.parse(pickupString, FORMATTER);

                LocalDateTime dropoff =
                        LocalDateTime.parse(dropoffString, FORMATTER);

                double durationMinutes =
                        Duration.between(pickup, dropoff).toSeconds() / 60.0;

                if (durationMinutes <= 0 || distance <= 0) {
                    return;
                }

                double speedKmph =
                        distance / (durationMinutes / 60.0);

                city.set(cityName);
                speed.set(speedKmph);

                context.write(city, speed);

            } catch (Exception e) {
                // Ignore malformed rows
            }
        }
    }

    public static class SpeedReducer
            extends Reducer<Text, DoubleWritable, Text, Text> {

        private final Text result = new Text();

        @Override
        protected void setup(Context context)
                throws IOException, InterruptedException {

            // Header
            context.write(new Text("city"), new Text("avg_speed_kmph"));
        }

        @Override
        public void reduce(Text key, Iterable<DoubleWritable> values,
                           Context context)
                throws IOException, InterruptedException {

            double sum = 0.0;
            long count = 0;

            for (DoubleWritable value : values) {
                sum += value.get();
                count++;
            }

            if (count > 0) {
                double average = sum / count;

                result.set(String.format(
                        Locale.US, "%.6f", average));

                context.write(key, result);
            }
        }
    }

    public static void main(String[] args) throws Exception {

        if (args.length != 2) {
            System.err.println(
                    "Usage: AvgSpeedByCity <input> <output>");
            System.exit(2);
        }

        Configuration conf = new Configuration();

        // Make MapReduce output CSV instead of tab-separated
        conf.set(
                "mapreduce.output.textoutputformat.separator",
                ","
        );

        Job job = Job.getInstance(conf, "Average Speed By City");

        job.setJarByClass(AvgSpeedByCity.class);

        job.setMapperClass(SpeedMapper.class);
        job.setReducerClass(SpeedReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // One reducer gives us one output file
        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(
                job, new Path(args[0]));

        FileOutputFormat.setOutputPath(
                job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
