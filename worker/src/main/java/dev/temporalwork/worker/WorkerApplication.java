package dev.temporalwork.worker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class WorkerApplication {
    public static void main(String[] args) {
        var application = new SpringApplication(WorkerApplication.class);
        application.setAdditionalProfiles("service");
        application.run(args);
    }
}
