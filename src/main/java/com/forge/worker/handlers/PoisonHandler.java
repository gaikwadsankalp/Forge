package com.forge.worker.handlers;

import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import com.forge.worker.PermanentJobException;
import org.springframework.stereotype.Component;

@Component
public class PoisonHandler implements JobHandler {
    @Override
    public String kind() {
        return "poison";
    }

    @Override
    public void handle(JobContext ctx) {
        throw new PermanentJobException("poison job failed permanently");
    }
}
