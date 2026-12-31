package com.chreplicator;

/** Something has to be changed by a person before this table can be replicated. */
class SetupException extends RuntimeException {

    SetupException(String message) {
        super(message);
    }
}
