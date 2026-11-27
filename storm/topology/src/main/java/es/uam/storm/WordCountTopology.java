package es.uam.storm;

import org.apache.storm.Config;
import org.apache.storm.StormSubmitter;
import org.apache.storm.topology.TopologyBuilder;
import org.apache.storm.tuple.Fields;

/**
 * Topología WordCount:  SentenceSpout -> SplitBolt -> CountBolt
 *
 * Uso:  storm jar wordcount.jar es.uam.storm.WordCountTopology <nombre>
 *       storm local wordcount.jar es.uam.storm.WordCountTopology <nombre>
 */
public class WordCountTopology {
    public static void main(String[] args) throws Exception {
        String name = args.length > 0 ? args[0] : "wordcount";

        TopologyBuilder builder = new TopologyBuilder();
        builder.setSpout("sentences", new SentenceSpout(), 1);
        builder.setBolt("split", new SplitBolt(), 2)
               .shuffleGrouping("sentences");
        builder.setBolt("count", new CountBolt(), 2)
               .fieldsGrouping("split", new Fields("word"));

        Config conf = new Config();
        conf.setNumWorkers(2);
        conf.setDebug(false);

        StormSubmitter.submitTopology(name, conf, builder.createTopology());
    }
}
