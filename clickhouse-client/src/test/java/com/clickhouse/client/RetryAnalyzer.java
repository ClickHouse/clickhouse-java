package com.clickhouse.client;

import org.testng.IRetryAnalyzer;
import org.testng.ITestResult;

/**
 * Runs a failed test again, at most {@link #MAX_RETRIES} times. Use it only for tests whose result
 * depends on timing, for example on how long a query runs on the server or the runner.
 */
public class RetryAnalyzer implements IRetryAnalyzer {
    private static final int MAX_RETRIES = 3;

    private int retries;

    @Override
    public boolean retry(ITestResult result) {
        return retries++ < MAX_RETRIES;
    }
}
