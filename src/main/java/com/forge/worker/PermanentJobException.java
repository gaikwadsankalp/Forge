package com.forge.worker;

/** Signals that repeating this job with the same input will not resolve the failure. */
public class PermanentJobException extends RuntimeException {
    public PermanentJobException(String message) {
        super(message);
    }
}
