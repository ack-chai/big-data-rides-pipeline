import java.io.IOException;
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

public class AvgFarePerKmByCity {

    public static class FareMapper
            extends Mapper<Object, Text, Text, DoubleWritable> {

        private final Text city = new Text();
        private final DoubleWritable farePerKm = new DoubleWritable();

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
                double distance = Double.parseDouble(fields[5].trim());
                double fare = Double.parseDouble(fields[6].trim());

                if (distance <= 0) {
                    return;
                }

                double farePerKmValue = fare / distance;

                city.set(cityName);
                farePerKm.set(farePerKmValue);

                context.write(city, farePerKm);

            } catch (Exception e) {
                // Ignore malformed rows
            }
        }
    }

    public static class FareReducer
            extends Reducer<Text, DoubleWritable, Text, Text> {

        private final Text result = new Text();

        @Override
        protected void setup(Context context)
                throws IOException, InterruptedException {

            // Header
            context.write(
                    new Text("city"),
                    new Text("avg_fare_per_km")
            );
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
                    "Usage: AvgFarePerKmByCity <input> <output>");
            System.exit(2);
        }

        Configuration conf = new Configuration();

        // CSV output
        conf.set(
                "mapreduce.output.textoutputformat.separator",
                ","
        );

        Job job = Job.getInstance(
                conf,
                "Average Fare Per KM By City"
        );

        job.setJarByClass(AvgFarePerKmByCity.class);

        job.setMapperClass(FareMapper.class);
        job.setReducerClass(FareReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(DoubleWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // One reducer = one output file
        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(
                job,
                new Path(args[0])
        );

        FileOutputFormat.setOutputPath(
                job,
                new Path(args[1])
        );

        System.exit(
                job.waitForCompletion(true) ? 0 : 1
        );
    }
}
