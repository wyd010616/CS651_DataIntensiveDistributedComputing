import io.bespin.java.util.Tokenizer;

import org.apache.log4j.Logger;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
// import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool; // parse command
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

import java.util.List;

public class FlinkWC {

    private static final Logger LOG = Logger.getLogger(FlinkWC.class);

    public static void main(String[] args) throws Exception{
        // set execute environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // parse command args
        final ParameterTool params = ParameterTool.fromArgs(args);
        final int threshold;
        if (!params.has("input") || !params.has("output")) {
            LOG.info("Usage: FlinkWC --input <path> --output <path>");
            return;
        }
        if (params.has("threshold")) {
            threshold = Integer.parseInt(params.get("threshold"));
        } else threshold = 0;
        
        final String workDir = "/u6/y584wang/cs451/project/flink_wc/";
        final String inputPath = workDir + params.get("input");
        final String outputPath = workDir + params.get("output");

        // read data
        // DataStreamSource<String> lineds = env.readTextFile("/u6/y584wang/cs451/project/flink_wc/data/Shakespeare.txt");
        FileSource<String> file = FileSource.forRecordStreamFormat(new TextLineInputFormat(), new Path(inputPath)).build();

        // not sensitive to time
        DataStreamSource<String> lineds = env.fromSource(file, WatermarkStrategy.noWatermarks(), "wc-data");
        
        SingleOutputStreamOperator<Tuple2<String, Long>> wordstream = lineds.flatMap((String line, Collector<Tuple2<String, Long>> out) -> {
            List<String> words = Tokenizer.tokenize(line);
            // List<String> words_clean = Arrays.asList(line.toLowerCase().split("\\W+")).stream().distinct().collect(Collectors.toList());
            for (String word : words) {
                if (word.length() > threshold) out.collect(Tuple2.of(word, 1L));
            }}).returns(Types.TUPLE(Types.STRING,Types.LONG)).keyBy(ds->ds.f0).sum(1);

                wordstream.writeAsText(outputPath);

                // wordstream.print();
                // wordstream.writeAsText(outputPath);

                // wordstream.addSink(new RichSinkFunction<Tuple2<String, Long>>() {
                //     @Override
                //     public void invoke(Tuple2<String, Long> value, Context context) throws Exception {
                //         int subtaskIndex = getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks();
                //         String fileName = outputPath + "/part-" + subtaskIndex;
                //         try (FileWriter writer = new FileWriter(fileName)) { 
                //             writer.write(value + System.lineSeparator());
                //             LOG.info("write write write success");
                //         } catch (IOException e) {
                //             LOG.info("write error");
                //         }
                //     }
                // }).setParallelism(env.getParallelism());

                // wordstream.writeAsText("output/path/prefix-" + env.getParallelism()).setParallelism(env.getParallelism());
                env.execute("Flink WordCount");
        }
    }
