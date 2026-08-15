package com.banco.batch;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class BatchJobsConfiguration {

    private static final Logger log = LoggerFactory.getLogger(BatchJobsConfiguration.class);

    @Bean
    public CommandLineRunner batchStarter(JobLauncher jobLauncher,
                                          Job dailyTransactionJob,
                                          Job monthlyInterestJob,
                                          Job annualStatementJob,
                                          @Value("${input.week}") String week) {
        return args -> {
            log.info("Lanzando jobs para input.week={}", week);
            runJob(jobLauncher, dailyTransactionJob, week);
            runJob(jobLauncher, monthlyInterestJob, week);
            runJob(jobLauncher, annualStatementJob, week);
        };
    }

    private void runJob(JobLauncher jobLauncher, Job job, String week) throws Exception {
        JobParameters params = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .addString("week", week)
                .toJobParameters();
        JobExecution execution = jobLauncher.run(job, params);
        log.info("Job ejecutado: {} -> {}", job.getName(), execution.getStatus());
    }
}
