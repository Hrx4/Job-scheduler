package com.jobscheduler.worker;

import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/** Scans repositories, the shared RunExecutor and the job handlers from common. */
@SpringBootApplication(scanBasePackages = {
        "com.jobscheduler.worker",
        "com.jobscheduler.common.repo",
        "com.jobscheduler.common.execution",
        "com.jobscheduler.common.handlers"})
public class WorkerApplication {

    /** Loads worker.yml, not application.yml, so all three services can share one classpath (e2e test). */
    public static final String CONFIG = "spring.config.name=worker";

    public static void main(String[] args) {
        new SpringApplicationBuilder(WorkerApplication.class).properties(CONFIG).run(args);
    }

    /**
     * If the claim itself throws (Postgres briefly down), retry the record 5 times, 1 s apart, then skip it.
     * Skipping is safe: the run is still QUEUED with a lease, so the reaper returns it to PENDING.
     */
    @Bean
    CommonErrorHandler kafkaErrorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(1000L, 5));
    }
}
