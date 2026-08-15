package com.banco.batch;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = "input.week=semana_3")
class Semana3IntegrationTest {

    @Autowired
    private JobLauncher jobLauncher;

    @Autowired
    @Qualifier("dailyTransactionJob")
    private Job dailyTransactionJob;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void dailyTransactionJobHandlesMalformedRowsWithoutAborting() throws Exception {
        JobExecution execution = jobLauncher.run(dailyTransactionJob,
                new JobParametersBuilder()
                        .addLong("timestamp", System.nanoTime())
                        .addString("week", "semana_3")
                        .toJobParameters());

        assertThat(execution.getExitStatus()).isEqualTo(ExitStatus.COMPLETED);

        Long total = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM daily_transaction_alerts WHERE input_week = 'semana_3'", Long.class);
        assertThat(total).isNotNull().isGreaterThan(500);

        Long invalidas = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM daily_transaction_alerts WHERE input_week = 'semana_3' AND anomaly_type <> 'VALID'",
                Long.class);
        assertThat(invalidas).isNotNull().isGreaterThan(0);
    }
}
