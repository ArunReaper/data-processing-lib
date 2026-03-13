package com.datalib.processor;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAccumulator;

final class EventAccumulator {

    private final String id;

    private final Set<Long> seenTimestamps = ConcurrentHashMap.newKeySet();

    private final AtomicLong count = new AtomicLong(0);
    private final DoubleAdder valueSum = new DoubleAdder();
    private final LongAccumulator minTs = new LongAccumulator(Long::min, Long.MAX_VALUE);
    private final LongAccumulator maxTs = new LongAccumulator(Long::max, Long.MIN_VALUE);

    EventAccumulator(String id) {
        this.id = id;
    }


    void accept(Event event) {
        if (!event.isValid()) {
            return;
        }
        // add(timestamp) returns true only on first insertion — atomic dedup.
        if (!seenTimestamps.add(event.timestamp())) {
            return;
        }
        minTs.accumulate(event.timestamp());
        maxTs.accumulate(event.timestamp());
        valueSum.add(event.value());
        count.incrementAndGet();
    }


    EventAccumulator merge(EventAccumulator other) {

        other.seenTimestamps.forEach(ts -> {
            if (seenTimestamps.add(ts)) {
                minTs.accumulate(ts);
                maxTs.accumulate(ts);
            }
        });


        return this;
    }

    EventStats toStats() {
        long n = count.get();
        if (n == 0) {
            return new EventStats(id, 0, 0, 0, Double.NaN);
        }
        return new EventStats(
                id,
                n,
                minTs.get(),
                maxTs.get(),
                valueSum.sum() / n
        );
    }

    String getId() {
        return id;
    }
}
