package com.forge.worker.handlers;

import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class EchoHandler implements JobHandler {
    private static final Logger log = LoggerFactory.getLogger(EchoHandler.class);

    @Override
    public String kind() {
        return "echo";
    }

    @Override
    public void handle(JobContext ctx) {
        log.info("Echo job {} executed on attempt {}", ctx.jobId(), ctx.attempt());
    }
}
