"""Bolt en Python: cuenta palabras manteniendo el estado en memoria."""
from collections import Counter

import storm


class CountBolt(storm.BasicBolt):
    def initialize(self, conf, context):
        self.counts = Counter()

    def process(self, tup):
        word = tup.values[0]
        self.counts[word] += 1
        storm.logInfo(f"##### [py] {word} -> {self.counts[word]}")
        storm.emit([word, self.counts[word]])


CountBolt().run()
