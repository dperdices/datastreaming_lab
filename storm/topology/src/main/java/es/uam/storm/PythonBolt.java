package es.uam.storm;

import java.util.Map;

import org.apache.storm.task.ShellBolt;
import org.apache.storm.topology.IRichBolt;
import org.apache.storm.topology.OutputFieldsDeclarer;
import org.apache.storm.tuple.Fields;

/**
 * Envoltorio Java de un bolt escrito en Python.
 * Storm lanza "python3 <script>" en el worker y se comunica con él por
 * stdin/stdout usando JSON (protocolo multilang).
 */
public class PythonBolt extends ShellBolt implements IRichBolt {
    private final String[] fields;

    public PythonBolt(String script, String... fields) {
        super("python3", script);
        this.fields = fields;
    }

    @Override
    public void declareOutputFields(OutputFieldsDeclarer declarer) {
        declarer.declare(new Fields(fields));
    }

    @Override
    public Map<String, Object> getComponentConfiguration() {
        return null;
    }
}
