package com.clickhouse.client.api.internal;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a constant of {@link com.clickhouse.client.api.ClientConfigProperties} whose value is a secret, for example a
 * password, a token or a private key. {@link com.clickhouse.client.api.ClientConfigProperties#isSensitive()} returns
 * {@code true} for such a constant. For internal use of the client only.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.FIELD)
public @interface SensitiveConfig {
}
