package com.clickhouse.client.api.auth;

/**
 * Factory SPI that creates a client-owned {@link TokenProvider} during
 * {@link com.clickhouse.client.api.Client.Builder#build()}.
 *
 * <p>Providers created through a {@code TokenProviderFactory} are owned by the {@code Client}
 * instance and closed automatically when {@link com.clickhouse.client.api.Client#close()} runs.</p>
 */
@FunctionalInterface
public interface TokenProviderFactory {

    /**
     * Creates a new {@link TokenProvider}.
     *
     * @return non-null token provider
     */
    TokenProvider create();
}
