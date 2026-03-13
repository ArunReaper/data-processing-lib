# Data Processing Library

A Java 17 library for processing streams of domain events and aggregating statistics per id.

Built as part of a technical assignment. The goal was to handle large streams without loading everything into memory, while also being correct under parallel execution.

---

## How to build and run tests

You need JDK 17+ and Maven 3.8+ installed.

```bash
git clone https://github.com/ArunReaper/data-processing-lib.git
cd data-processing-lib
mvn test
```

To just build the jar:

```bash
mvn package -DskipTests
```

---

## How to use it

```java
Stream<Event> events = ...; // your event source

Map<String, EventStats> stats = EventProcessor.process(events);

stats.forEach((id, s) -> {
    System.out.println(id + " → count=" + s.count() + ", mean=" + s.mean());
});
```

Works with both sequential and parallel streams.

---

## What it does

For each unique event id, it calculates:

- Total count of valid events
- Minimum and maximum timestamp
- Arithmetic mean of the value

Invalid events are discarded — this means null/blank ids, NaN values, negative values, and infinite values. Duplicate events (same id + timestamp) are counted only once.

---

## Project structure

```
src/main/java/com/datalib/processor/
    Event.java            input record + validation logic
    EventStats.java       immutable result record
    EventProcessor.java   main entry point + collector logic

src/test/java/com/datalib/processor/
    EventProcessorTest.java
```

---

## Design notes

**Memory** — uses a custom `Collector` instead of the standard `groupingBy`. The built-in approach buffers all events per key into a list before reducing, which would load the entire stream into memory. The custom collector keeps only a running count, sum, min and max per id — so memory usage depends on the number of distinct ids, not the total number of events.

**Parallelism** — the collector does not use the `CONCURRENT` characteristic. Instead each thread gets its own private map to accumulate into (no sharing, no locks). When two threads finish, their results are merged by the combiner step. Cross-partition duplicate detection happens during the merge using `putIfAbsent`.

**Deduplication** — each partition stores a `timestamp → value` map per id. This serves as both the dedup gate and the value store needed for accurate merges across partitions.

---

## Assumptions

- Zero is a valid value (boundary inclusive)
- Infinite values are treated as invalid alongside NaN
- When two events share the same id and timestamp, the first one encountered is kept
- The stream is finite — infinite streams are not supported

---

## Dependencies

No runtime dependencies. JUnit 5 for tests only.
