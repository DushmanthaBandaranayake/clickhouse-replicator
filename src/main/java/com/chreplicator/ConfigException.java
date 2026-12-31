package com.chreplicator;

/** A setting in application.yml has to be corrected. */
class ConfigException extends IllegalArgumentException {

    ConfigException(String message) {
        super(message);
    }
}
