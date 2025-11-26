import io.bespin.java.util.Tokenizer;

import org.apache.log4j.Logger;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.utils.ParameterTool; // parse command
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

import java.util.List;

public class FlinkRTWC {

    private static final Logger LOG = Logger.getLogger(FlinkRTWC.class);

    public static void main(String[] args) throws Exception{
        // set execute environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // parse command args
        final ParameterTool params = ParameterTool.fromArgs(args);
        final String outputPath;
        int flag = 0;
        if (!params.has("port")) {
            LOG.info("Usage: FlinkRTWC --port <port>");
            return;
        }
        final int port_id = Integer.parseInt(params.get("port"));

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
            }}).returns(Types.TUPLE(Types.STRING,Types.LONG)).keyBy(ds->ds.f0).sum(1);

                outds.print();
                
                if( flag == 1 ){
                    outds.writeAsText(outputPath);
                }

                env.execute("Flink Real-time WordCount");
        }
    }
