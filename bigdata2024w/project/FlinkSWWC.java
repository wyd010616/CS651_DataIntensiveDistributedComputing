import io.bespin.java.util.Tokenizer;

import org.apache.log4j.Logger;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.datastream.DataStream;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool; // parse command
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.util.Collector;

import java.util.List;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter; // format time data


public class FlinkSWWC {

    private static final Logger LOG = Logger.getLogger(FlinkSWWC.class);

    // define the aggregation function to sum the counts
    // ACC, V, R -> acc_function, value_in, result_out
    private static class SumAggregate implements AggregateFunction<Tuple2<String, Long>, Long, Long> {
        @Override
        public Long createAccumulator() {
            return 0L;
        }

        @Override
        public Long add(Tuple2<String, Long> value, Long accumulator) {
            return accumulator + value.f1;
        }

        @Override
        public Long getResult(Long accumulator) {
            return accumulator;
        }

        @Override
        public Long merge(Long a, Long b) {
            return a + b;
        }
    }

    // define the ProcessWindowFunction to attach the timestamp
    // input, output, key, window
    private static class AttachWindowEndTimestamp extends ProcessWindowFunction<Long, Tuple3<String, Long, String>, String, TimeWindow> {
        @Override
        public void process(String key, Context context, Iterable<Long> elements, Collector<Tuple3<String, Long, String>> out) {
            // the output of the aggregate is a single long value
            Long sum = elements.iterator().next(); 
            // format data
            Long windowEndTimeMillis = context.window().getEnd();
            Instant windowEndInstant = Instant.ofEpochMilli(windowEndTimeMillis);
            // format time by using DateTimeFormatter
            DateTimeFormatter formatter = DateTimeFormatter.ISO_INSTANT.withZone(ZoneId.systemDefault());
            String formattedWindowEndTime = formatter.format(windowEndInstant);
            out.collect(new Tuple3<>(key, sum, formattedWindowEndTime));
        }
    }

    public static void main(String[] args) throws Exception{
        // set execute environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // parse command args
        final ParameterTool params = ParameterTool.fromArgs(args);
        final String outputPath;
        int flag = 0;
        if (!params.has("port") || !params.has("window")) {
            LOG.info("Usage: FlinkRTWC --port <port> --window <window size>");
            return;
        }
        final int port_id = Integer.parseInt(params.get("port"));
        final int window = Integer.parseInt(params.get("window"));

        final String workDir = "/u6/y584wang/cs451/project/flink_wc/";
        if (params.has("output")) {
            flag = 1;
            outputPath = workDir + params.get("output");
        } else {outputPath = "";}
        
        // read real-time data from socket
        DataStream<String> linuxds = env.socketTextStream("localhost", port_id);

        DataStream<Tuple2<String, Long>> outds = linuxds.flatMap((String line, Collector<Tuple2<String, Long>> out) -> {
            List<String> words = Tokenizer.tokenize(line);
            // List<String> words_clean = Arrays.asList(line.toLowerCase().split("\\W+")).stream().distinct().collect(Collectors.toList());
            for (String word : words) {
                if (word.length() > 0) out.collect(Tuple2.of(word, 1L));
            }}).returns(Types.TUPLE(Types.STRING,Types.LONG));
        
        DataStream<Tuple3<String, Long, String>> outtds = outds.keyBy(ds->ds.f0)
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(window)))
                .aggregate(new SumAggregate(), new AttachWindowEndTimestamp());
                
                outtds.print();

                if( flag == 1 ){
                    outtds.writeAsText(outputPath);
                }

                env.execute("Flink Real-time WordCount with Sliding Window");
        }
    }
