package com.datalib.processor;

public record Event(
        String id,
        long timestamp,   // epoch millis
        double value
) {

    public boolean isValid() {
        return id != null
                && !id.isBlank()
                && !Double.isNaN(value)
                && !Double.isInfinite(value)
                && value >= 0.0;
    }
}
