package com.chreplicator;

/** A request to ClickHouse failed, either in the server or on the way to it. */
public class ClickHouseException extends RuntimeException {

    public ClickHouseException(String message, Throwable cause) {
        super(message, cause);
    }
}
