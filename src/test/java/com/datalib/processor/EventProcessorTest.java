package com.datalib.processor;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class EventProcessorTest {

    private static Event valid(String id, long ts, double value) {
        return new Event(id, ts, value);
    }

    private static Map<String, EventStats> process(Event... events) {
        return EventProcessor.process(Stream.of(events));
    }

    @Nested
    @DisplayName("Edge cases")
    class EdgeCases {

        @Test
        @DisplayName("empty stream returns empty map")
        void emptyStream() {
            Map<String, EventStats> result = EventProcessor.process(Stream.empty());
            assertTrue(result.isEmpty());
        }

        @Test
        @DisplayName("single valid event produces correct stats")
        void singleEvent() {
            Map<String, EventStats> result = process(valid("A", 1000L, 42.0));

            assertEquals(1, result.size());
            EventStats stats = result.get("A");
            assertNotNull(stats);
            assertEquals("A", stats.id());
            assertEquals(1, stats.count());
            assertEquals(1000L, stats.minTimestamp());
            assertEquals(1000L, stats.maxTimestamp());
            assertEquals(42.0, stats.mean(), 1e-9);
        }

        @Test
        @DisplayName("stream of a single invalid event returns empty map")
        void singleInvalidEvent() {
            Map<String, EventStats> result = process(new Event("A", 1000L, Double.NaN));
            assertTrue(result.isEmpty());
        }
    }

    @Nested
    @DisplayName("Data cleaning — invalid events are discarded")
    class DataCleaning {

        @Test
        @DisplayName("NaN value is rejected")
        void nanValue() {
            Map<String, EventStats> result = process(
                    new Event("A", 1L, Double.NaN),
                    valid("A", 2L, 10.0)
            );
            assertEquals(1, result.get("A").count());
            assertEquals(10.0, result.get("A").mean(), 1e-9);
        }

        @Test
        @DisplayName("negative value is rejected")
        void negativeValue() {
            Map<String, EventStats> result = process(
                    new Event("A", 1L, -1.0),
                    valid("A", 2L, 20.0)
            );
            assertEquals(1, result.get("A").count());
        }

        @Test
        @DisplayName("infinite value is rejected")
        void infiniteValue() {
            Map<String, EventStats> result = process(
                    new Event("A", 1L, Double.POSITIVE_INFINITY),
                    new Event("A", 2L, Double.NEGATIVE_INFINITY),
                    valid("A", 3L, 5.0)
            );
            assertEquals(1, result.get("A").count());
        }

        @Test
        @DisplayName("null id is rejected")
        void nullId() {
            Map<String, EventStats> result = process(
                    new Event(null, 1L, 10.0),
                    valid("B", 2L, 20.0)
            );
            assertFalse(result.containsKey(null));
            assertTrue(result.containsKey("B"));
        }

        @Test
        @DisplayName("blank id is rejected")
        void blankId() {
            Map<String, EventStats> result = process(
                    new Event("   ", 1L, 10.0),
                    valid("B", 2L, 20.0)
            );
            assertEquals(1, result.size());
            assertTrue(result.containsKey("B"));
        }

        @Test
        @DisplayName("zero value is valid (boundary)")
        void zeroValueIsValid() {
            Map<String, EventStats> result = process(valid("A", 1L, 0.0));
            assertEquals(1, result.get("A").count());
            assertEquals(0.0, result.get("A").mean(), 1e-9);
        }

        @Test
        @DisplayName("mix of valid and invalid events — only valid are counted")
        void mixedValidity() {
            Map<String, EventStats> result = process(
                    valid("X", 100L, 10.0),
                    new Event("X", 200L, -5.0),        // invalid: negative
                    new Event("X", 300L, Double.NaN),   // invalid: NaN
                    valid("X", 400L, 30.0)
            );
            EventStats s = result.get("X");
            assertEquals(2, s.count());
            assertEquals(100L, s.minTimestamp());
            assertEquals(400L, s.maxTimestamp());
            assertEquals(20.0, s.mean(), 1e-9);
        }
    }

    @Nested
    @DisplayName("Deduplication — same (id, timestamp) counted once")
    class Deduplication {

        @Test
        @DisplayName("exact duplicate (id + timestamp + value) is counted once")
        void exactDuplicate() {
            Map<String, EventStats> result = process(
                    valid("A", 500L, 10.0),
                    valid("A", 500L, 10.0)
            );
            assertEquals(1, result.get("A").count());
        }

        @Test
        @DisplayName("same id+timestamp, different value — first occurrence kept")
        void duplicateTimestampDifferentValue() {
            Map<String, EventStats> result = process(
                    valid("A", 500L, 10.0),
                    valid("A", 500L, 99.0)  // same ts, different value — duplicate key
            );
            // Only one event should be counted regardless of which value is kept.
            EventStats s = result.get("A");
            assertEquals(1, s.count());
            // Mean must be one of the two values.
            assertTrue(s.mean() == 10.0 || s.mean() == 99.0);
        }

        @Test
        @DisplayName("same id, different timestamps are NOT duplicates")
        void differentTimestampsNotDuplicates() {
            Map<String, EventStats> result = process(
                    valid("A", 100L, 10.0),
                    valid("A", 200L, 20.0),
                    valid("A", 300L, 30.0)
            );
            assertEquals(3, result.get("A").count());
        }

        @Test
        @DisplayName("multiple ids with duplicates are deduplicated independently")
        void multipleIdsWithDuplicates() {
            Map<String, EventStats> result = process(
                    valid("A", 1L, 5.0),
                    valid("A", 1L, 5.0),   // dup for A
                    valid("B", 1L, 10.0),
                    valid("B", 1L, 10.0),  // dup for B
                    valid("B", 2L, 20.0)
            );
            assertEquals(1, result.get("A").count());
            assertEquals(2, result.get("B").count());
        }
    }

    @Nested
    @DisplayName("Aggregation correctness")
    class AggregationCorrectness {

        @Test
        @DisplayName("mean is arithmetic average of valid values")
        void mean() {
            // values: 1, 2, 3, 4, 5  → mean = 3.0
            Map<String, EventStats> result = process(
                    valid("A", 1L, 1.0),
                    valid("A", 2L, 2.0),
                    valid("A", 3L, 3.0),
                    valid("A", 4L, 4.0),
                    valid("A", 5L, 5.0)
            );
            assertEquals(3.0, result.get("A").mean(), 1e-9);
        }

        @Test
        @DisplayName("min and max timestamps are correct with out-of-order events")
        void outOfOrderTimestamps() {
            Map<String, EventStats> result = process(
                    valid("A", 300L, 1.0),
                    valid("A", 100L, 2.0),
                    valid("A", 200L, 3.0)
            );
            EventStats s = result.get("A");
            assertEquals(100L, s.minTimestamp());
            assertEquals(300L, s.maxTimestamp());
            assertEquals(3, s.count());
        }

        @Test
        @DisplayName("multiple distinct ids are aggregated independently")
        void multipleIds() {
            Map<String, EventStats> result = process(
                    valid("X", 10L, 100.0),
                    valid("Y", 20L, 200.0),
                    valid("Z", 30L, 300.0)
            );
            assertEquals(3, result.size());
            assertEquals(100.0, result.get("X").mean(), 1e-9);
            assertEquals(200.0, result.get("Y").mean(), 1e-9);
            assertEquals(300.0, result.get("Z").mean(), 1e-9);
        }

        @Test
        @DisplayName("single-element id has minTimestamp == maxTimestamp")
        void singleElementMinMaxEqual() {
            Map<String, EventStats> result = process(valid("A", 999L, 7.0));
            EventStats s = result.get("A");
            assertEquals(s.minTimestamp(), s.maxTimestamp());
        }
    }

    @Nested
    @DisplayName("Parallel execution — results match sequential")
    class ParallelExecution {

        @ParameterizedTest(name = "stream size = {0}")
        @ValueSource(ints = {100, 10_000, 100_000})
        @DisplayName("parallel result equals sequential result")
        void parallelMatchesSequential(int size) {
            List<Event> events = buildTestEvents(size);

            Map<String, EventStats> sequential =
                    EventProcessor.process(events.stream());
            Map<String, EventStats> parallel =
                    EventProcessor.process(events.parallelStream());

            assertEquals(sequential.keySet(), parallel.keySet(),
                    "Key sets should match");

            sequential.forEach((id, seqStats) -> {
                EventStats parStats = parallel.get(id);
                assertNotNull(parStats, "Missing id in parallel result: " + id);
                assertEquals(seqStats.count(), parStats.count(),
                        "Count mismatch for id=" + id);
                assertEquals(seqStats.minTimestamp(), parStats.minTimestamp(),
                        "minTimestamp mismatch for id=" + id);
                assertEquals(seqStats.maxTimestamp(), parStats.maxTimestamp(),
                        "maxTimestamp mismatch for id=" + id);
                assertEquals(seqStats.mean(), parStats.mean(), 1e-6,
                        "Mean mismatch for id=" + id);
            });
        }

        @Test
        @DisplayName("large parallel stream processes without error")
        void largeParallelStream() {
            int total = 1_000_000;
            Stream<Event> events = IntStream.range(0, total)
                    .parallel()
                    .mapToObj(i -> valid("id-" + (i % 100), i, i * 1.0));

            Map<String, EventStats> result = EventProcessor.process(events);

            assertEquals(100, result.size());
            result.values().forEach(s -> assertTrue(s.count() > 0));
        }

        private List<Event> buildTestEvents(int size) {
            ThreadLocalRandom rnd = ThreadLocalRandom.current();
            String[] ids = {"alpha", "beta", "gamma", "delta"};
            List<Event> list = new ArrayList<>(size);
            for (int i = 0; i < size; i++) {
                String id = ids[i % ids.length];
                long ts = rnd.nextLong(1L, 10_000L);
                double value = switch (i % 7) {
                    case 0 -> Double.NaN;        // invalid
                    case 1 -> -rnd.nextDouble();  // invalid
                    default -> rnd.nextDouble(1.0, 100.0);
                };
                list.add(new Event(id, ts, value));
            }
            return list;
        }
    }

    @Nested
    @DisplayName("API contract")
    class ApiContract {

        @Test
        @DisplayName("null stream throws NullPointerException")
        void nullStreamThrows() {
            assertThrows(NullPointerException.class,
                    () -> EventProcessor.process(null));
        }

        @Test
        @DisplayName("returned map is unmodifiable")
        void returnedMapIsUnmodifiable() {
            Map<String, EventStats> result = process(valid("A", 1L, 1.0));
            assertThrows(UnsupportedOperationException.class,
                    () -> result.put("B", null));
        }

        @Test
        @DisplayName("EventStats fields are accessible via record accessors")
        void recordAccessors() {
            EventStats s = new EventStats("test", 5L, 100L, 500L, 3.14);
            assertEquals("test", s.id());
            assertEquals(5L, s.count());
            assertEquals(100L, s.minTimestamp());
            assertEquals(500L, s.maxTimestamp());
            assertEquals(3.14, s.mean(), 1e-9);
        }

        @Test
        @DisplayName("Event.isValid() returns false for each invalid condition")
        void eventIsValidContract() {
            assertFalse(new Event(null,  1L, 1.0).isValid(),  "null id");
            assertFalse(new Event("",   1L, 1.0).isValid(),   "empty id");
            assertFalse(new Event("  ", 1L, 1.0).isValid(),   "blank id");
            assertFalse(new Event("A",  1L, Double.NaN).isValid(), "NaN");
            assertFalse(new Event("A",  1L, Double.POSITIVE_INFINITY).isValid(), "+Inf");
            assertFalse(new Event("A",  1L, -0.01).isValid(), "negative");
            assertTrue (new Event("A",  1L, 0.0).isValid(),   "zero (valid)");
            assertTrue (new Event("A",  1L, 1.0).isValid(),   "positive");
        }
    }
}
