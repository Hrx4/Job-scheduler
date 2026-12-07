package com.jobscheduler.scheduler;

import com.jobscheduler.common.messaging.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Scans only the parts of common it needs: repositories and cron planning, not handlers. */
@SpringBootApplication(scanBasePackages = {
        "com.jobscheduler.scheduler",
        "com.jobscheduler.common.repo",
        "com.jobscheduler.common.schedule"})
@EnableScheduling
public class SchedulerApplication {

    /** Loads scheduler.yml, not application.yml, so all three services can share one classpath (e2e test). */
    public static final String CONFIG = "spring.config.name=scheduler";

    public static void main(String[] args) {
        new SpringApplicationBuilder(SchedulerApplication.class).properties(CONFIG).run(args);
    }

    /** One topic per priority (ADR-010), created on startup if missing. Partition count caps worker parallelism. */
    @Bean
    KafkaAdmin.NewTopics jobTopics() {
        return new KafkaAdmin.NewTopics(Topics.ALL.stream()
                .map(name -> TopicBuilder.name(name).partitions(Topics.PARTITIONS).replicas(1).build())
                .toArray(NewTopic[]::new));
    }
}
