package com.forge.worker.handlers;

import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class SleepHandler implements JobHandler {
    private final ObjectMapper json;

    public SleepHandler(ObjectMapper json) {
        this.json = json;
    }

    @Override
    public String kind() {
        return "sleep";
    }

    @Override
    public void handle(JobContext ctx) throws InterruptedException {
        var ms = json.readTree(ctx.payloadJson()).path("ms");
        if (!ms.isIntegralNumber() || !ms.canConvertToLong() || ms.longValue() < 0) {
            throw new IllegalArgumentException("sleep requires a nonnegative integer ms");
        }
        Thread.sleep(ms.longValue());
    }
}
