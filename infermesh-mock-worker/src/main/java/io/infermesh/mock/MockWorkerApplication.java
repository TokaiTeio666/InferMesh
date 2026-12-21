package io.infermesh.mock;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(WorkerProperties.class)
public class MockWorkerApplication {

    public static void main(String[] args) {
        SpringApplication.run(MockWorkerApplication.class, args);
    }
}
