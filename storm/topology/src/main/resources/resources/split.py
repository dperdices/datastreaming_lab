"""Bolt en Python: divide cada frase en palabras (protocolo multilang de Storm)."""
import storm


class SplitBolt(storm.BasicBolt):
    def process(self, tup):
        for word in tup.values[0].split():
            storm.emit([word])  # BasicBolt: anclaje y ack automáticos


SplitBolt().run()
