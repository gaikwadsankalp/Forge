package com.forge.worker.handlers;

import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class SleepHandler implements JobHandler {
    private static final long LOSS_CHECK_MILLIS = 100;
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
        long remaining = ms.longValue();
        do {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            if (ctx.leaseLost().get()) {
                return;
            }
            long chunk = Math.min(remaining, LOSS_CHECK_MILLIS);
            Thread.sleep(chunk);
            remaining -= chunk;
        } while (remaining > 0);
    }
}
