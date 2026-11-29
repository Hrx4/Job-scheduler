package com.jobscheduler.api;

import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Scans api + all of common (repositories, executor, handlers for the local worker). Not all of com.jobscheduler:
 * in the e2e test the scheduler and worker classes share the classpath and must not start inside the API.
 */
@SpringBootApplication(scanBasePackages = {"com.jobscheduler.api", "com.jobscheduler.common"})
@EnableScheduling
public class ApiApplication {

    /** Loads api.yml, not application.yml, so all three services can share one classpath (e2e test). */
    public static final String CONFIG = "spring.config.name=api";

    public static void main(String[] args) {
        new SpringApplicationBuilder(ApiApplication.class).properties(CONFIG).run(args);
    }
}
