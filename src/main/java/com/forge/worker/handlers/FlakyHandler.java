package com.forge.worker.handlers;

import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import com.forge.worker.PermanentJobException;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class FlakyHandler implements JobHandler {
    private final ObjectMapper json;

    public FlakyHandler(ObjectMapper json) {
        this.json = json;
    }

    @Override
    public String kind() {
        return "flaky";
    }

    @Override
    public void handle(JobContext ctx) {
        var failures = json.readTree(ctx.payloadJson()).path("failures");
        if (!failures.isIntegralNumber() || !failures.canConvertToInt() || failures.intValue() < 0) {
            throw new PermanentJobException("flaky requires a nonnegative 32-bit integer failures field");
        }
        if (ctx.attempt() <= failures.intValue()) {
            throw new IllegalStateException("flaky failure on cycle attempt " + ctx.attempt());
        }
    }
}
