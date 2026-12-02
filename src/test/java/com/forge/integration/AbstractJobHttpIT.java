package com.forge.integration;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "forge.retry.default-max-attempts=9")
public abstract class AbstractJobHttpIT extends AbstractPostgresIT {
    private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    @LocalServerPort private int port;
    @Autowired protected ObjectMapper json;
    @Autowired protected JdbcClient jdbc;

    protected HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).timeout(Duration.ofSeconds(20));
    }

    protected HttpResponse<String> post(String body) throws Exception {
        return CLIENT.send(request("/v1/jobs").header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    protected HttpResponse<String> replay(String id) throws Exception {
        return CLIENT.send(request("/v1/jobs/" + id + "/replay").POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    protected HttpResponse<String> get(String id) throws Exception {
        return getPath("/v1/jobs/" + id);
    }

    protected HttpResponse<String> getPath(String path) throws Exception {
        return CLIENT.send(request(path).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    protected JsonNode body(HttpResponse<String> response) {
        return json.readTree(response.body());
    }

    protected long countKey(String queue, String key) {
        return jdbc.sql("SELECT count(*) FROM jobs WHERE queue=:queue AND idempotency_key=:key")
                .param("queue", queue).param("key", key).query(Long.class).single();
    }
}
