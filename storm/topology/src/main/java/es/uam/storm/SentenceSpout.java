package es.uam.storm;

import java.util.Map;
import java.util.Random;
import java.util.UUID;

import org.apache.storm.spout.SpoutOutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.topology.OutputFieldsDeclarer;
import org.apache.storm.topology.base.BaseRichSpout;
import org.apache.storm.tuple.Fields;
import org.apache.storm.tuple.Values;
import org.apache.storm.utils.Utils;

/** Spout que emite frases aleatorias de forma indefinida. */
public class SentenceSpout extends BaseRichSpout {
    private static final String[] SENTENCES = {
        "el streaming procesa datos en movimiento",
        "storm procesa tuplas en tiempo real",
        "un spout emite tuplas y un bolt las procesa",
        "zookeeper coordina nimbus y los supervisores",
        "los datos en movimiento no esperan"
    };

    private SpoutOutputCollector collector;
    private Random random;

    @Override
    public void open(Map<String, Object> conf, TopologyContext ctx, SpoutOutputCollector collector) {
        this.collector = collector;
        this.random = new Random();
    }

    @Override
    public void nextTuple() {
        Utils.sleep(200); // ~5 frases/s por task
        String sentence = SENTENCES[random.nextInt(SENTENCES.length)];
        // El messageId (UUID) activa el seguimiento ack/fail (at-least-once)
        collector.emit(new Values(sentence), UUID.randomUUID().toString());
    }

    @Override
    public void declareOutputFields(OutputFieldsDeclarer declarer) {
        declarer.declare(new Fields("sentence"));
    }
}
