package com.banco.batch;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = "input.week=semana_1")
class BatchJobsConfigurationTest {

    @Autowired
    private JobLauncher jobLauncher;

    @Autowired
    @Qualifier("dailyTransactionJob")
    private Job dailyTransactionJob;

    @Autowired
    @Qualifier("monthlyInterestJob")
    private Job monthlyInterestJob;

    @Autowired
    @Qualifier("annualStatementJob")
    private Job annualStatementJob;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void contextLoadsAndJobsAreRegistered() {
        assertThat(jobLauncher).isNotNull();
        assertThat(dailyTransactionJob).isNotNull();
        assertThat(monthlyInterestJob).isNotNull();
        assertThat(annualStatementJob).isNotNull();
    }

    @Test
    void dailyTransactionJobCompletesAndProducesSummary() throws Exception {
        JobExecution execution = jobLauncher.run(dailyTransactionJob, uniqueParams("semana_1"));

        assertThat(execution.getExitStatus()).isEqualTo(ExitStatus.COMPLETED);
        Long alerts = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM daily_transaction_alerts WHERE input_week = 'semana_1'", Long.class);
        Long summaries = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM daily_transaction_summary WHERE input_week = 'semana_1'", Long.class);
        assertThat(alerts).isNotNull().isGreaterThan(0);
        assertThat(summaries).isNotNull().isGreaterThan(0);
    }

    @Test
    void monthlyInterestJobUpdatesAccountBalances() throws Exception {
        JobExecution execution = jobLauncher.run(monthlyInterestJob, uniqueParams("semana_1"));

        assertThat(execution.getExitStatus()).isEqualTo(ExitStatus.COMPLETED);
        Long processed = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM monthly_interest_results WHERE input_week = 'semana_1' AND status = 'PROCESSED'",
                Long.class);
        Long cuentas = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM cuentas", Long.class);
        assertThat(processed).isNotNull().isGreaterThan(0);
        assertThat(cuentas).isNotNull().isGreaterThan(0);
    }

    @Test
    void annualStatementJobGeneratesReport() throws Exception {
        JobExecution execution = jobLauncher.run(annualStatementJob, uniqueParams("semana_1"));

        assertThat(execution.getExitStatus()).isEqualTo(ExitStatus.COMPLETED);
        Long report = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM annual_account_report WHERE input_week = 'semana_1'", Long.class);
        assertThat(report).isNotNull().isGreaterThan(0);
    }

    private JobParameters uniqueParams(String week) {
        return new JobParametersBuilder()
                .addLong("timestamp", System.nanoTime())
                .addString("week", week)
                .toJobParameters();
    }
}
