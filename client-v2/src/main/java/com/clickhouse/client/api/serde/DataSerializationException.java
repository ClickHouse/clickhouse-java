package com.clickhouse.client.api.serde;

import com.clickhouse.client.api.ClientException;

/**
 * Thrown by POJO and value serializers or deserializers when converting between Java objects and ClickHouse values fails.
 * <p>
 * Use only for object-mapping or value-conversion failures (such as a failing POJO getter/setter), not for transport
 * or stream {@link java.io.IOException}s.
 */
public class DataSerializationException extends ClientException {

    public DataSerializationException(String message) {
        super(message);
    }

    public DataSerializationException(String message, Throwable cause) {
        super(message, cause);
    }

    public DataSerializationException(Object obj, POJOFieldSerializer serializer, Exception e) {
        super("Failed to serialize data '" + obj + "' with serializer '" + serializer + "'", e);
    }
}
