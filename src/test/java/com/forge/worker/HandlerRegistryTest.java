package com.forge.worker;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

import com.forge.worker.handlers.EchoHandler;
import com.forge.worker.handlers.FlakyHandler;
import com.forge.worker.handlers.PoisonHandler;
import com.forge.worker.handlers.SleepHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class HandlerRegistryTest {
    private final JsonMapper json = JsonMapper.builder().build();
    private final List<JobHandler> handlers = List.of(new EchoHandler(), new SleepHandler(json),
            new FlakyHandler(json), new PoisonHandler());
    private final HandlerRegistry registry = new HandlerRegistry(handlers);

    @Test
    void resolvesBuiltInsAcrossThreads() throws Exception {
        try (var pool = Executors.newFixedThreadPool(4)) {
            var tasks = IntStream.range(0, 64).mapToObj(i -> (Callable<JobHandler>) () ->
                    registry.resolve(handlers.get(i % handlers.size()).kind())).toList();
            var results = pool.invokeAll(tasks);
            for (int i = 0; i < results.size(); i++) {
                assertThat(results.get(i).get()).isSameAs(handlers.get(i % handlers.size()));
            }
        }
    }

    @Test
    void unknownKindFailsPermanentlyAtLookup() {
        assertThatThrownBy(() -> registry.resolve("absent")).isInstanceOf(PermanentJobException.class);
    }

    @Test
    void rejectsDuplicateKind() {
        assertThatIllegalArgumentException().isThrownBy(() ->
                new HandlerRegistry(List.of(new EchoHandler(), new EchoHandler()))).withMessageContaining("echo");
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = "   ")
    void requiresNonblankKind(String kind) {
        var handler = mock(JobHandler.class);
        when(handler.kind()).thenReturn(kind);
        assertThatIllegalArgumentException().isThrownBy(() -> new HandlerRegistry(List.of(handler)));
    }

    @Test
    void rejectsMissingHandler() {
        assertThatIllegalArgumentException().isThrownBy(() -> new HandlerRegistry(Arrays.asList(new EchoHandler(), null)));
    }
}
