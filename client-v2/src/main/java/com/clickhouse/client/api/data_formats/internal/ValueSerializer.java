package com.clickhouse.client.api.data_formats.internal;

import java.io.IOException;
import java.io.OutputStream;

public abstract class ValueSerializer {

    public abstract void serialize(OutputStream out, Object value) throws IOException;

}
