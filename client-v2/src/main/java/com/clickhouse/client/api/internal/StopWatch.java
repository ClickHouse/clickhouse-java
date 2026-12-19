package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.metrics.Metric;

import java.util.concurrent.TimeUnit;

public class StopWatch implements Metric {

    long elapsedNanoTime = 0;
    long startNanoTime;
    private boolean frozen;

    public StopWatch() {
        // do nothing
    }

    public StopWatch(long startNanoTime) {
        this.startNanoTime = startNanoTime;
    }

    public void start() {
        startNanoTime = System.nanoTime();
        frozen = false;
    }

    public void stop() {
        if (!frozen) {
            elapsedNanoTime = System.nanoTime() - startNanoTime;
        }
    }

    /**
     * Keeps the current measurement: later {@link #stop()} calls are ignored until the next {@link #start()}.
     */
    public void freeze() {
        frozen = true;
    }

    /**
     * Returns the elapsed time in milliseconds.
     * @return
     */
    public long getElapsedTime() {
        return TimeUnit.NANOSECONDS.toMillis(elapsedNanoTime);
    }

    public long getElapsedNanos() {
        return elapsedNanoTime;
    }

    @Override
    public String toString() {
        return "{" +
                "\"elapsedNanoTime\"=" + elapsedNanoTime +
                ", \"elapsedTime\"=" + getElapsedTime() +
                '}';
    }

    @Override
    public long getLong() {
        return getElapsedTime();
    }
}
