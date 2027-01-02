package com.clickhouse.client.api.metadata;

import com.clickhouse.client.api.ClientException;

/**
 * Thrown when a requested column name or index does not exist in a record or schema.
 */
public class NoSuchColumnException extends ClientException {

    public NoSuchColumnException(String message) {
        super(message);
    }
}
