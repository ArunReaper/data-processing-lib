package com.datalib.processor;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BinaryOperator;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collector;
import java.util.stream.Stream;

public final class EventProcessor {

    private EventProcessor() { /* utility class */ }

    public static Map<String, EventStats> process(Stream<Event> events) {
        if (events == null) {
            throw new NullPointerException("events stream must not be null");
        }

        Map<String, MutableStats> accumulated;
        try (events) {
            accumulated = events.collect(new EventStatsCollector());
        }

        Map<String, EventStats> result = new HashMap<>(accumulated.size() * 2);
        accumulated.forEach((id, stats) -> result.put(id, stats.toEventStats(id)));
        return Collections.unmodifiableMap(result);
    }

    static final class MutableStats {

        private final Map<Long, Double> timestampValues = new HashMap<>();

        private long   count        = 0;
        private double valueSum     = 0.0;
        private long   minTimestamp = Long.MAX_VALUE;
        private long   maxTimestamp = Long.MIN_VALUE;

        void accumulate(Event event) {
            if (!event.isValid()) {
                return;
            }
            if (timestampValues.putIfAbsent(event.timestamp(), event.value()) != null) {
                return;
            }
            count++;
            valueSum += event.value();
            if (event.timestamp() < minTimestamp) minTimestamp = event.timestamp();
            if (event.timestamp() > maxTimestamp) maxTimestamp = event.timestamp();
        }

        void merge(MutableStats other) {
            other.timestampValues.forEach((ts, val) -> {
                if (timestampValues.putIfAbsent(ts, val) == null) {
                    count++;
                    valueSum += val;
                    if (ts < minTimestamp) minTimestamp = ts;
                    if (ts > maxTimestamp) maxTimestamp = ts;
                }
            });
        }

        EventStats toEventStats(String id) {
            if (count == 0) {
                return new EventStats(id, 0, 0, 0, Double.NaN);
            }
            return new EventStats(id, count, minTimestamp, maxTimestamp, valueSum / count);
        }
    }

    private static final class EventStatsCollector
            implements Collector<Event, HashMap<String, MutableStats>,
                                 Map<String, MutableStats>> {

        @Override
        public Supplier<HashMap<String, MutableStats>> supplier() {
            return HashMap::new; // one fresh map per thread-partition
        }

        @Override
        public BiConsumer<HashMap<String, MutableStats>, Event> accumulator() {
            return (map, event) -> {
                if (event == null || !event.isValid()) return;
                map.computeIfAbsent(event.id(), k -> new MutableStats())
                   .accumulate(event);
            };
        }

        @Override
        public BinaryOperator<HashMap<String, MutableStats>> combiner() {
            return (left, right) -> {
                right.forEach((id, rightStats) ->
                        left.merge(id, rightStats, (leftStats, rs) -> {
                            leftStats.merge(rs);
                            return leftStats;
                        })
                );
                return left;
            };
        }

        @Override
        public Function<HashMap<String, MutableStats>,
                        Map<String, MutableStats>> finisher() {
            return map -> map;
        }

        @Override
        public Set<Characteristics> characteristics() {
            // UNORDERED only. NOT CONCURRENT — each thread owns its container.
            return Set.of(Characteristics.UNORDERED);
        }
    }
}
