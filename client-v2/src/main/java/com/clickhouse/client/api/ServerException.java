package com.clickhouse.client.api;

/**
 * Error returned in an HTTP error response from ClickHouse (or from an HTTP intermediary when no ClickHouse error
 * header is present, with {@link #getCode()} set to {@link #CODE_UNKNOWN}).
 * <p>
 * Created by the transport error-response reader with the server error code, HTTP status code, and {@code queryId}.
 * Do not throw {@code ServerException} for client-side validation, stream-decoding, or local I/O errors.
 */
public class ServerException extends ClickHouseException {

    public static final int CODE_UNKNOWN = 0;

    public static final int TABLE_NOT_FOUND = 60;

    public static final int UNKNOWN_SETTING = 115;

    public static final int EXECUTION_TIMEOUT = 159;

    public static final int UNKNOWN_USER = 192;

    public static final int WRONG_PASSWORD = 193;

    public static final int REQUIRED_PASSWORD = 194;

    public static final int AUTHENTICATION_FAILED = 516;

    public static final int USER_EXPIRED = 720;

    public static final int NOTHING_TO_KILL = 785;

    private final int code;

    private final int transportProtocolCode;

    private final String queryId;

    public ServerException(int code, String message, int transportProtocolCode, String queryId) {
        super(message);
        this.code = code;
        this.transportProtocolCode = transportProtocolCode;
        this.isRetryable = discoverIsRetryable(code, message, transportProtocolCode);
        this.queryId = queryId;
    }

    /**
     * Returns CH server error code. May return 0 if code is unknown.
     * @return - error code from server response
     */
    public int getCode() {
        return code;
    }

    /**
     * Returns error code of underlying transport protocol. For example, HTTP status.
     * By default, will return {@code 500 } what is derived from HTTP Server Internal Error.
     *
     * @return - transport status code
     */
    public int getTransportProtocolCode() {
        return transportProtocolCode;
    }

    @Override
    public boolean isRetryable() {
        return super.isRetryable();
    }

    /**
     * Returns query ID that is returned by server in {@link com.clickhouse.client.api.http.ClickHouseHttpProto#HEADER_QUERY_ID}
     * @return query id non-null string
     */
    public String getQueryId() {
        return queryId;
    }

    private boolean discoverIsRetryable(int code, String message, int transportProtocolCode) {
        // Let's check if we have a ServerException to reference the error code
        // https://github.com/ClickHouse/ClickHouse/blob/master/src/Common/ErrorCodes.cpp
        switch (code) {
            case 3: // UNEXPECTED_END_OF_FILE
            case 107: // FILE_DOESNT_EXIST
            case 164: // READONLY
            case 202: // TOO_MANY_SIMULTANEOUS_QUERIES
            case 203: // NO_FREE_CONNECTION
            case 209: // SOCKET_TIMEOUT
            case 210: // NETWORK_ERROR
            case 241: // MEMORY_LIMIT_EXCEEDED
            case 242: // TABLE_IS_READ_ONLY
            case 252: // TOO_MANY_PARTS
            case 285: // TOO_FEW_LIVE_REPLICAS
            case 319: // UNKNOWN_STATUS_OF_INSERT
            case 425: // SYSTEM_ERROR
            case 999: // KEEPER_EXCEPTION
                return true;
        };
        return false;
    }

    /**
     * Not every server code is listed - only most common
     */
    public enum ErrorCodes {

        UNKNOWN(0),
        TABLE_NOT_FOUND(60),
        DATABASE_NOT_FOUND(81),
        UNKNOWN_SETTING(115),

        ;

        private int code;

        ErrorCodes(int code) {
            this.code = code;
        }

        public int getCode() {
            return code;
        }
    }
}
