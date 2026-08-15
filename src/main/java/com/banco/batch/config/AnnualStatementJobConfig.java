package com.banco.batch.config;

import javax.sql.DataSource;

import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.batch.item.database.BeanPropertyItemSqlParameterSourceProvider;
import org.springframework.batch.item.database.JdbcBatchItemWriter;
import org.springframework.batch.item.file.FlatFileItemReader;
import org.springframework.batch.item.file.FlatFileParseException;
import org.springframework.batch.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import com.banco.batch.model.AnnualAccountRecord;
import com.banco.batch.model.AnnualAccountSummary;
import com.banco.batch.shared.BatchSkipListener;
import com.banco.batch.shared.DateParser;

@Configuration
public class AnnualStatementJobConfig {

    static final String JOB_NAME = "annualStatementJob";

    @Bean
    @StepScope
    public FlatFileItemReader<AnnualAccountRecord> annualStatementReader(
            @Value("#{jobParameters['week']}") String week) {
        return new FlatFileItemReaderBuilder<AnnualAccountRecord>()
                .name("annualStatementReader")
                .resource(new FileSystemResource("data/" + week + "/cuentas_anuales.csv"))
                .linesToSkip(1)
                .delimited()
                .names("cuentaId", "fecha", "transaccion", "monto", "descripcion")
                .fieldSetMapper(fieldSet -> new AnnualAccountRecord(
                        fieldSet.readLong("cuentaId"),
                        fieldSet.readString("fecha"),
                        fieldSet.readString("transaccion"),
                        fieldSet.readBigDecimal("monto"),
                        fieldSet.readString("descripcion")))
                .build();
    }

    @Bean
    @StepScope
    public ItemProcessor<AnnualAccountRecord, AnnualAccountSummary> annualStatementProcessor(
            @Value("#{jobParameters['week']}") String week) {
        return item -> {
            if (item == null) return null;
            if (item.cuentaId() == null) {
                return invalid(item, "INVALID_ID", week);
            }
            if (item.monto() == null) {
                return invalid(item, "INVALID_AMOUNT", week);
            }
            if (item.transaccion() == null || item.transaccion().isBlank()) {
                return invalid(item, "INVALID_TX_TYPE", week);
            }
            if (item.descripcion() == null || item.descripcion().isBlank()) {
                return invalid(item, "MISSING_DESCRIPTION", week);
            }
            if (DateParser.parse(item.fecha()).isEmpty()) {
                return invalid(item, "INVALID_DATE", week);
            }
            if (!item.transaccion().equalsIgnoreCase("deposito")
                    && !item.transaccion().equalsIgnoreCase("retiro")) {
                return invalid(item, "UNKNOWN_TX_TYPE", week);
            }
            return new AnnualAccountSummary(item.cuentaId(), item.fecha(), item.transaccion(), item.monto(),
                    item.descripcion(), "VALID", week);
        };
    }

    private AnnualAccountSummary invalid(AnnualAccountRecord item, String status, String week) {
        return new AnnualAccountSummary(item.cuentaId(), item.fecha(), item.transaccion(), item.monto(),
                item.descripcion(), status, week);
    }

    @Bean
    public JdbcBatchItemWriter<AnnualAccountSummary> annualStatementWriter(DataSource dataSource) {
        JdbcBatchItemWriter<AnnualAccountSummary> writer = new JdbcBatchItemWriter<>();
        writer.setDataSource(dataSource);
        writer.setSql("INSERT INTO annual_account_summary "
                + "(cuenta_id, fecha, transaccion, monto, descripcion, status, input_week) "
                + "VALUES (:cuentaId, :fecha, :transaccion, :monto, :descripcion, :status, :inputWeek)");
        writer.setItemSqlParameterSourceProvider(new BeanPropertyItemSqlParameterSourceProvider<>());
        return writer;
    }

    @Bean
    public Step annualStatementStep(JobRepository jobRepository,
                                    PlatformTransactionManager transactionManager,
                                    FlatFileItemReader<AnnualAccountRecord> annualStatementReader,
                                    ItemProcessor<AnnualAccountRecord, AnnualAccountSummary> annualStatementProcessor,
                                    JdbcBatchItemWriter<AnnualAccountSummary> annualStatementWriter) {
        return new StepBuilder("annualStatementStep", jobRepository)
                .<AnnualAccountRecord, AnnualAccountSummary>chunk(50, transactionManager)
                .reader(annualStatementReader)
                .processor(annualStatementProcessor)
                .writer(annualStatementWriter)
                .faultTolerant()
                .skip(FlatFileParseException.class)
                .skip(NumberFormatException.class)
                .skip(IllegalArgumentException.class)
                .skipLimit(500)
                .retry(org.springframework.dao.TransientDataAccessException.class)
                .retryLimit(3)
                .listener(new BatchSkipListener<AnnualAccountRecord, AnnualAccountSummary>("annualStatementStep"))
                .build();
    }

    @Bean
    @StepScope
    public Tasklet annualStatementCleanupTasklet(JdbcTemplate jdbcTemplate, @Value("#{jobParameters['week']}") String week) {
        return (contribution, chunkContext) -> {
            jdbcTemplate.update("DELETE FROM annual_account_summary WHERE input_week = ?", week);
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };
    }

    @Bean
    public Step annualStatementCleanupStep(JobRepository jobRepository,
                                           PlatformTransactionManager transactionManager,
                                           Tasklet annualStatementCleanupTasklet) {
        return new StepBuilder("annualStatementCleanupStep", jobRepository)
                .tasklet(annualStatementCleanupTasklet, transactionManager)
                .build();
    }

    @Bean
    @StepScope
    public Tasklet annualAccountReportTasklet(JdbcTemplate jdbcTemplate, @Value("#{jobParameters['week']}") String week) {
        return (contribution, chunkContext) -> {
            jdbcTemplate.update("DELETE FROM annual_account_report WHERE input_week = ?", week);
            jdbcTemplate.update(
                    "INSERT INTO annual_account_report "
                            + "(cuenta_id, total_movimientos, total_depositos, total_retiros, saldo_neto, input_week) "
                            + "SELECT cuenta_id, "
                            + "  COUNT(*), "
                            + "  COALESCE(SUM(CASE WHEN LOWER(transaccion) = 'deposito' THEN monto ELSE 0 END), 0), "
                            + "  COALESCE(SUM(CASE WHEN LOWER(transaccion) = 'retiro' THEN monto ELSE 0 END), 0), "
                            + "  COALESCE(SUM(CASE WHEN LOWER(transaccion) = 'deposito' THEN monto ELSE -monto END), 0), "
                            + "  ? "
                            + "FROM annual_account_summary "
                            + "WHERE status = 'VALID' AND input_week = ? "
                            + "GROUP BY cuenta_id",
                    week, week);
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };
    }

    @Bean
    public Step annualAccountReportStep(JobRepository jobRepository,
                                        PlatformTransactionManager transactionManager,
                                        Tasklet annualAccountReportTasklet) {
        return new StepBuilder("annualAccountReportStep", jobRepository)
                .tasklet(annualAccountReportTasklet, transactionManager)
                .build();
    }

    @Bean
    public Job annualStatementJob(JobRepository jobRepository,
                                  Step annualStatementCleanupStep,
                                  Step annualStatementStep,
                                  Step annualAccountReportStep) {
        return new JobBuilder(JOB_NAME, jobRepository)
                .start(annualStatementCleanupStep)
                .next(annualStatementStep)
                .next(annualAccountReportStep)
                .build();
    }
}
