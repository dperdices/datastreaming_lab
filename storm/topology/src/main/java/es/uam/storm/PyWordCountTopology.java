package es.uam.storm;

import org.apache.storm.Config;
import org.apache.storm.StormSubmitter;
import org.apache.storm.topology.TopologyBuilder;
import org.apache.storm.tuple.Fields;

/**
 * WordCount con bolts en Python:
 *   SentenceSpout (Java) -> split.py -> count.py
 *
 * Uso:  storm jar wordcount.jar es.uam.storm.PyWordCountTopology <nombre>
 */
public class PyWordCountTopology {
    public static void main(String[] args) throws Exception {
        String name = args.length > 0 ? args[0] : "pywordcount";

        TopologyBuilder builder = new TopologyBuilder();
        builder.setSpout("sentences", new SentenceSpout(), 1);
        builder.setBolt("split", new PythonBolt("split.py", "word"), 2)
               .shuffleGrouping("sentences");
        builder.setBolt("count", new PythonBolt("count.py", "word", "count"), 2)
               .fieldsGrouping("split", new Fields("word"));

        Config conf = new Config();
        conf.setNumWorkers(2);
        StormSubmitter.submitTopology(name, conf, builder.createTopology());
    }
}
