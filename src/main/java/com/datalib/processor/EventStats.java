package com.datalib.processor;

public record EventStats(
        String id,
        long count,
        long minTimestamp,
        long maxTimestamp,
        double mean
) {

    @Override
    public String toString() {
        return "EventStats{id='%s', count=%d, minTs=%d, maxTs=%d, mean=%.6f}"
                .formatted(id, count, minTimestamp, maxTimestamp, mean);
    }
}
