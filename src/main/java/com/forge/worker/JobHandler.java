package com.forge.worker;

public interface JobHandler {
    String kind();
    void handle(JobContext ctx) throws Exception;
}
