package com.jobscheduler.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.jobscheduler.api.ApiApplication;
import com.jobscheduler.scheduler.SchedulerApplication;
import com.jobscheduler.worker.WorkerApplication;
import com.jobscheduler.worker.WorkerIdentity;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * The whole system in one test: real api, scheduler and worker Spring apps, real Postgres and Kafka.
 * A job goes in over REST and must come out SUCCEEDED having passed through every service:
 * api (insert) -> scheduler (SKIP LOCKED, publish) -> Kafka -> worker (claim, run, complete).
 *
 * <p>Each module's own tests fake its neighbours; this one catches wiring bugs between them
 * (topic name, message format, config, state hand-offs).
 */
@Testcontainers(disabledWithoutDocker = true)
class EndToEndTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");
    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.0");

    static final List<ConfigurableApplicationContext> apps = new ArrayList<>();
    static RestClient http;
    static String workerId;
    static RestClient workerMetrics;
    static RestClient schedulerMetrics;

    @BeforeAll
    static void startServices() {
        // Order matters: api runs Flyway, scheduler creates the topic, worker consumes it.
        ConfigurableApplicationContext api = start(ApiApplication.class, ApiApplication.CONFIG);
        ConfigurableApplicationContext scheduler = start(SchedulerApplication.class, SchedulerApplication.CONFIG,
                "--scheduler.poll-interval-ms=100", "--scheduler.reaper-interval-ms=500",
                "--scheduler.backlog-interval-ms=200");
        ConfigurableApplicationContext worker = start(WorkerApplication.class, WorkerApplication.CONFIG,
                "--jobs.retry.base-ms=200", "--jobs.retry.cap-ms=500"); // retries in ms, not 10 s

        workerId = worker.getBean(WorkerIdentity.class).id();
        String port = api.getEnvironment().getProperty("local.server.port");
        http = RestClient.builder()
                .baseUrl("http://localhost:" + port + "/api/v1")
                .defaultHeader("X-API-Key", "dev-key")
                .build();
        workerMetrics = metricsClient(worker);
        schedulerMetrics = metricsClient(scheduler);
    }

    @AfterAll
    static void stopServices() {
        for (int i = apps.size() - 1; i >= 0; i--) { // reverse start order: worker first
            apps.get(i).close();
        }
    }

    @Test
    void jobFlowsThroughAllServicesToSuccess() {
        String jobId = submit("""
                {"type": "SEND_EMAIL", "payload": {"to": "a@example.com"}}""");

        await().atMost(Duration.ofSeconds(30)).until(() -> latestStatus(jobId).equals("SUCCEEDED"));

        JsonNode run = runs(jobId).get(0);
        JsonNode attempt = run.get("attempts").get(0);
        assertThat(run.get("attempts")).hasSize(1);
        assertThat(attempt.get("outcome").asText()).isEqualTo("SUCCEEDED");
        assertThat(attempt.get("workerId").asText()).isEqualTo(workerId); // the worker app ran it, not the API
    }

    /** Each priority has its own topic and listener (ADR-010); HIGH and LOW must both get through. */
    @Test
    void highAndLowPriorityJobsRunThroughTheirOwnTopics() {
        String high = submit("""
                {"type": "SEND_EMAIL", "priority": "HIGH", "payload": {"to": "h@example.com"}}""");
        String low = submit("""
                {"type": "SEND_EMAIL", "priority": "LOW", "payload": {"to": "l@example.com"}}""");

        await().atMost(Duration.ofSeconds(30)).until(() ->
                latestStatus(high).equals("SUCCEEDED") && latestStatus(low).equals("SUCCEEDED"));
        assertThat(runs(high).get(0).get("attempts").get(0).get("workerId").asText()).isEqualTo(workerId);
    }

    @Test
    void failedAttemptIsRetriedThroughTheScheduler() {
        // Attempt 1 fails -> worker sets PENDING + backoff -> scheduler re-queues -> Kafka -> worker again.
        String jobId = submit("""
                {"type": "GENERATE_REPORT", "payload": {"durationMs": 10, "failUntilAttempt": 1}}""");

        await().atMost(Duration.ofSeconds(30)).until(() -> latestStatus(jobId).equals("SUCCEEDED"));

        List<String> outcomes = runs(jobId).get(0).get("attempts").findValuesAsText("outcome");
        assertThat(outcomes).containsExactly("FAILED", "SUCCEEDED");
    }

    @Test
    void manyJobsEachRunExactlyOnce() {
        List<String> jobIds = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            jobIds.add(submit("""
                    {"type": "GENERATE_REPORT", "payload": {"durationMs": 20}}"""));
        }

        await().atMost(Duration.ofSeconds(60)).until(() ->
                jobIds.stream().allMatch(id -> latestStatus(id).equals("SUCCEEDED")));

        for (String id : jobIds) {
            assertThat(runs(id).get(0).get("attempts")).as("attempts of job %s", id).hasSize(1);
        }
    }

    /** The names Grafana queries must exist on the real /actuator/prometheus endpoints, buckets included. */
    @Test
    void metricsAreExposedForPrometheus() {
        String jobId = submit("""
                {"type": "SEND_EMAIL", "payload": {"to": "m@example.com"}}""");
        await().atMost(Duration.ofSeconds(30)).until(() -> latestStatus(jobId).equals("SUCCEEDED"));

        String worker = workerMetrics.get().uri("/actuator/prometheus").retrieve().body(String.class);
        assertThat(worker)
                .contains("job_start_delay_seconds_bucket{")
                .contains("job_run_duration_seconds_count{")
                .contains("outcome=\"SUCCEEDED\"")
                .contains("worker_claim_seconds_bucket{")
                .contains("worker_handler_slots_busy")
                .contains("worker_handler_slots ");

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(schedulerMetrics.get().uri("/actuator/prometheus").retrieve().body(String.class))
                        .contains("scheduler_poll_seconds_bucket{")
                        .contains("scheduler_batch_size_count")
                        .contains("runs_backlog{")
                        .contains("runs_oldest_due_seconds"));
    }

    // ---- helpers ----
    private static RestClient metricsClient(ConfigurableApplicationContext app) {
        return RestClient.create("http://localhost:" + app.getEnvironment().getProperty("local.server.port"));
    }


    private static ConfigurableApplicationContext start(Class<?> app, String configName, String... extra) {
        List<String> args = new ArrayList<>(List.of(
                "--server.port=0",
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers()));
        args.addAll(List.of(extra));
        ConfigurableApplicationContext ctx = new SpringApplicationBuilder(app)
                .properties(configName)
                .run(args.toArray(String[]::new));
        apps.add(ctx);
        return ctx;
    }

    private static String submit(String json) {
        JsonNode body = http.post().uri("/jobs").contentType(MediaType.APPLICATION_JSON).body(json)
                .retrieve().body(JsonNode.class);
        return body.get("jobId").asText();
    }

    private static String latestStatus(String jobId) {
        return http.get().uri("/jobs/{id}", jobId).retrieve().body(JsonNode.class)
                .path("latestRun").path("status").asText();
    }

    private static JsonNode runs(String jobId) {
        return http.get().uri("/jobs/{id}/runs", jobId).retrieve().body(JsonNode.class);
    }
}
