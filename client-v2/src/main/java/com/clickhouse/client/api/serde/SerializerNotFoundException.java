package com.clickhouse.client.api.serde;

import com.clickhouse.client.api.ClientException;

/**
 * Thrown when POJO serialization or deserialization is requested for a class that was not registered with the client.
 */
public class SerializerNotFoundException extends ClientException {

    public SerializerNotFoundException(Class<?> pojoClass) {
        super("Serializer not found for the class '" + pojoClass.getName() + "'");
    }
}
