package io.github.invince.taskengine.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.api.TaskType;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

/**
 * R6: real HTTP exposure of the actuator endpoints end-to-end (random port,
 * actual web server) instead of testing the endpoint objects in isolation.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "management.endpoints.web.exposure.include=health,metrics,taskengine",
                "taskengine.engines.orders.queue=orders",
                "taskengine.engines.orders.backend=local",
                "taskengine.engines.orders.spawn-mode=LAZY",
                "taskengine.engines.orders.concurrency=2"
        })
class ActuatorHttpEndToEndTest {

    @SpringBootApplication
    static class TestApp {
        public static void main(String[] args) { SpringApplication.run(TestApp.class, args); }
    }

    @Configuration
    static class TaskConfig {
        @Bean
        TaskType<Integer, Integer> tripleType() {
            return TaskType.of("http.triple", Integer.class, Integer.class, (n, ctx) -> n * 3);
        }
    }

    @LocalServerPort int port;

    private final HttpClient http = HttpClient.newHttpClient();

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void healthEndpointIsUpOverHttp() throws Exception {
        var response = get("/actuator/health");
        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("\"status\":\"UP\""), "body: " + response.body());
    }

    @Test
    void metricsEndpointExposesEngineMetersOverHttp() throws Exception {
        var response = get("/actuator/metrics");
        assertEquals(200, response.statusCode());
        assertTrue(response.body().contains("\"names\":"), "body: " + response.body());
        assertTrue(response.body().contains("worker.queue.depth"),
                "engine meters must be registered: " + response.body());
    }
}
