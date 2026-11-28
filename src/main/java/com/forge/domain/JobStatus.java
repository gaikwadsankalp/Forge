package com.forge.domain;

public enum JobStatus {
    READY("ready"), RUNNING("running"), SUCCEEDED("succeeded"), DEAD("dead");

    private final String databaseValue;

    JobStatus(String databaseValue) {
        this.databaseValue = databaseValue;
    }

    public String databaseValue() {
        return databaseValue;
    }

    public static JobStatus fromDatabase(String value) {
        for (JobStatus status : values()) {
            if (status.databaseValue.equals(value)) {
                return status;
            }
        }
        throw new IllegalArgumentException("Unknown job status: " + value);
    }
}
