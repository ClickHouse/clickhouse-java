package com.clickhouse.jdbc.internal;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.ClientMisconfigurationException;
import com.clickhouse.client.api.ConnectionInitiationException;
import com.clickhouse.client.api.ServerException;

import java.net.MalformedURLException;
import java.sql.SQLDataException;
import java.sql.SQLException;

/**
 * Helper class for building {@link SQLException}.
 */
public final class ExceptionUtils {
    public static final String SQL_STATE_CLIENT_ERROR = "HY000";
    public static final String SQL_STATE_OPERATION_CANCELLED = "HY008";
    public static final String SQL_STATE_CONNECTION_EXCEPTION = "08000";
    public static final String SQL_STATE_SQL_ERROR = "07000";
    public static final String SQL_STATE_NO_DATA = "02000";
    public static final String SQL_STATE_INVALID_SCHEMA = "3F000";
    public static final String SQL_STATE_INVALID_TX_STATE = "25000";
    public static final String SQL_STATE_DATA_EXCEPTION = "22000";
    private static final String SQL_STATE_TABLE_NOT_FOUND = "42S02";
    // Used only when feature is not supported
    public static final String SQL_STATE_FEATURE_NOT_SUPPORTED = "0A000";
    // Used only when method is called on wrong object type (for example, PreparedStatement.addBatch(String))
    public static final String SQL_STATE_WRONG_OBJECT_TYPE = "42809";
    public static final String SQL_STATE_TYPE_MISMATCH = "2200G";

    private ExceptionUtils() {}//Private constructor

    // https://en.wikipedia.org/wiki/SQLSTATE

    /**
     * Convert a {@link Exception} to a {@link SQLException}.
     * @param cause {@link Exception} to convert
     * @return Converted {@link SQLException}
     */
    public static SQLException toSqlState(Exception cause) {
        return toSqlState( null, null, cause);
    }

    /**
     * Convert a {@link Exception} to a {@link SQLException}.
     * @param message Custom message to use
     * @param cause {@link Exception} to convert
     * @return Converted {@link SQLException}
     */
    public static SQLException toSqlState(String message, String debugMessage, Exception cause) {
        if (cause == null) {
            return new SQLException(message == null ? "Unknown client error" : message, SQL_STATE_CLIENT_ERROR);
        }

        String exceptionMessage = message == null ? cause.getMessage() : message;

        if (cause instanceof SQLException) {
            return (SQLException) cause;
        } else if (cause instanceof ClientMisconfigurationException) {
            return new SQLException(exceptionMessage, SQL_STATE_CLIENT_ERROR, cause);
        } else if (cause instanceof ConnectionInitiationException) {
            return new SQLException(exceptionMessage, SQL_STATE_CONNECTION_EXCEPTION, cause);
        } else if (cause instanceof ServerException) {
            int errorCode = ((ServerException) cause).getCode();
            String sqlState = errorCode == ServerException.TABLE_NOT_FOUND
                    ? SQL_STATE_TABLE_NOT_FOUND
                    : SQL_STATE_DATA_EXCEPTION;
            return new SQLException(exceptionMessage, sqlState, errorCode, cause);
        } else if (cause instanceof ClientException) {
            return new SQLException(exceptionMessage, SQL_STATE_CLIENT_ERROR, cause);
        } else if (cause instanceof MalformedURLException) {
            return new SQLDataException(exceptionMessage, SQL_STATE_DATA_EXCEPTION, cause);
        }

        return new SQLException(exceptionMessage, SQL_STATE_CLIENT_ERROR, cause);//Default
    }

    /**
     * Returns the exception of the result sets and the result set metadata for a column label that they do not have.
     *
     * @param columnLabel the label that the caller gave
     * @return the exception to throw
     */
    public static SQLException columnNotFound(String columnLabel) {
        return new SQLException("Column \"" + columnLabel + "\" does not exist.", SQL_STATE_CLIENT_ERROR);
    }

    /**
     * Returns the exception of the result sets and the result set metadata for a column index out of the range from 1
     * to the column count.
     *
     * @param columnIndex the 1-based index that the caller gave
     * @return the exception to throw
     */
    public static SQLException columnIndexOutOfRange(int columnIndex) {
        return new SQLException("Column index out of range: " + columnIndex, SQL_STATE_CLIENT_ERROR);
    }

    public static Throwable getRootCause(Throwable throwable) {
        Throwable cause = throwable;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }
}
