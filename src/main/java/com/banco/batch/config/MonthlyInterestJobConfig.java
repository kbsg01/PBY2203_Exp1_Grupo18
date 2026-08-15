package com.banco.batch.config;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashSet;
import java.util.Set;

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
import org.springframework.batch.item.file.transform.FieldSet;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import com.banco.batch.model.MonthlyInterestRecord;
import com.banco.batch.model.MonthlyInterestResult;
import com.banco.batch.shared.BatchSkipListener;

@Configuration
public class MonthlyInterestJobConfig {

    static final String JOB_NAME = "monthlyInterestJob";

    private static final BigDecimal RATE_AHORRO = new BigDecimal("0.05");
    private static final BigDecimal RATE_PRESTAMO = new BigDecimal("0.08");

    @Bean
    @StepScope
    public FlatFileItemReader<MonthlyInterestRecord> monthlyInterestReader(
            @Value("#{jobParameters['week']}") String week) {
        return new FlatFileItemReaderBuilder<MonthlyInterestRecord>()
                .name("monthlyInterestReader")
                .resource(new FileSystemResource("data/" + week + "/intereses.csv"))
                .linesToSkip(1)
                .delimited()
                .names("cuentaId", "nombre", "saldo", "edad", "tipo")
                .fieldSetMapper(fieldSet -> new MonthlyInterestRecord(
                        readOptionalLong(fieldSet, "cuentaId"),
                        fieldSet.readString("nombre"),
                        readOptionalBigDecimal(fieldSet, "saldo"),
                        readOptionalInt(fieldSet, "edad"),
                        fieldSet.readString("tipo")))
                .build();
    }

    private Long readOptionalLong(FieldSet fs, String name) {
        String raw = fs.readString(name);
        if (raw == null || raw.isBlank()) return null;
        try { return Long.parseLong(raw.trim()); } catch (NumberFormatException e) { return null; }
    }

    private Integer readOptionalInt(FieldSet fs, String name) {
        String raw = fs.readString(name);
        if (raw == null || raw.isBlank()) return null;
        try { return Integer.parseInt(raw.trim()); } catch (NumberFormatException e) { return null; }
    }

    private BigDecimal readOptionalBigDecimal(FieldSet fs, String name) {
        String raw = fs.readString(name);
        if (raw == null || raw.isBlank()) return null;
        try { return new BigDecimal(raw.trim()); } catch (NumberFormatException e) { return null; }
    }

    @Bean
    @StepScope
    public ItemProcessor<MonthlyInterestRecord, MonthlyInterestResult> monthlyInterestProcessor(
            @Value("#{jobParameters['week']}") String week) {
        Set<Long> seen = new HashSet<>();
        return item -> {
            if (item == null) return null;
            if (item.cuentaId() != null && !seen.add(item.cuentaId())) {
                return invalid(item, "DUPLICATE_ID", week);
            }
            if (item.cuentaId() == null) {
                return invalid(item, "INVALID_ID", week);
            }
            if (item.saldo() == null || item.saldo().compareTo(BigDecimal.ZERO) < 0) {
                return invalid(item, "INVALID_BALANCE", week);
            }
            if (item.edad() == null || item.edad() < 18 || item.edad() > 100) {
                return invalid(item, "INVALID_AGE", week);
            }
            if (item.tipo() == null
                    || (!item.tipo().equalsIgnoreCase("ahorro") && !item.tipo().equalsIgnoreCase("prestamo"))) {
                return invalid(item, "INVALID_TYPE", week);
            }
            BigDecimal rate = item.tipo().equalsIgnoreCase("ahorro") ? RATE_AHORRO : RATE_PRESTAMO;
            BigDecimal interestAmount = item.saldo().multiply(rate).setScale(2, RoundingMode.HALF_UP);
            BigDecimal finalBalance = item.saldo().add(interestAmount).setScale(2, RoundingMode.HALF_UP);
            return new MonthlyInterestResult(item.cuentaId(), item.nombre(), item.tipo(), item.saldo(), rate,
                    interestAmount, finalBalance, "2024-01", "PROCESSED", week);
        };
    }

    private MonthlyInterestResult invalid(MonthlyInterestRecord item, String status, String week) {
        BigDecimal saldo = item.saldo() == null ? BigDecimal.ZERO : item.saldo();
        return new MonthlyInterestResult(item.cuentaId(), item.nombre(), item.tipo(), saldo, BigDecimal.ZERO,
                BigDecimal.ZERO, saldo, "N/A", status, week);
    }

    @Bean
    public JdbcBatchItemWriter<MonthlyInterestResult> monthlyInterestWriter(DataSource dataSource) {
        JdbcBatchItemWriter<MonthlyInterestResult> writer = new JdbcBatchItemWriter<>();
        writer.setDataSource(dataSource);
        writer.setSql("INSERT INTO monthly_interest_results "
                + "(account_id, nombre, tipo, balance, interest_rate, interest_amount, final_balance, processed_month, status, input_week) "
                + "VALUES (:accountId, :nombre, :tipo, :balance, :interestRate, :interestAmount, :finalBalance, :processedMonth, :status, :inputWeek)");
        writer.setItemSqlParameterSourceProvider(new BeanPropertyItemSqlParameterSourceProvider<>());
        return writer;
    }

    @Bean
    public Step monthlyInterestStep(JobRepository jobRepository,
                                    PlatformTransactionManager transactionManager,
                                    FlatFileItemReader<MonthlyInterestRecord> monthlyInterestReader,
                                    ItemProcessor<MonthlyInterestRecord, MonthlyInterestResult> monthlyInterestProcessor,
                                    JdbcBatchItemWriter<MonthlyInterestResult> monthlyInterestWriter) {
        return new StepBuilder("monthlyInterestStep", jobRepository)
                .<MonthlyInterestRecord, MonthlyInterestResult>chunk(50, transactionManager)
                .reader(monthlyInterestReader)
                .processor(monthlyInterestProcessor)
                .writer(monthlyInterestWriter)
                .faultTolerant()
                .skip(FlatFileParseException.class)
                .skip(NumberFormatException.class)
                .skip(IllegalArgumentException.class)
                .skipLimit(500)
                .retry(org.springframework.dao.TransientDataAccessException.class)
                .retryLimit(3)
                .listener(new BatchSkipListener<MonthlyInterestRecord, MonthlyInterestResult>("monthlyInterestStep"))
                .build();
    }

    @Bean
    @StepScope
    public Tasklet monthlyInterestCleanupTasklet(JdbcTemplate jdbcTemplate, @Value("#{jobParameters['week']}") String week) {
        return (contribution, chunkContext) -> {
            jdbcTemplate.update("DELETE FROM monthly_interest_results WHERE input_week = ?", week);
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };
    }

    @Bean
    public Step monthlyInterestCleanupStep(JobRepository jobRepository,
                                           PlatformTransactionManager transactionManager,
                                           Tasklet monthlyInterestCleanupTasklet) {
        return new StepBuilder("monthlyInterestCleanupStep", jobRepository)
                .tasklet(monthlyInterestCleanupTasklet, transactionManager)
                .build();
    }

    @Bean
    @StepScope
    public Tasklet accountBalanceUpsertTasklet(JdbcTemplate jdbcTemplate, @Value("#{jobParameters['week']}") String week) {
        return (contribution, chunkContext) -> {
            jdbcTemplate.update(
                    "MERGE INTO cuentas (account_id, nombre, tipo, saldo_final, updated_at) "
                            + "SELECT account_id, MAX(nombre), MAX(tipo), MAX(final_balance), CURRENT_TIMESTAMP "
                            + "FROM monthly_interest_results "
                            + "WHERE input_week = ? AND status = 'PROCESSED' "
                            + "GROUP BY account_id",
                    week);
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };
    }

    @Bean
    public Step accountBalanceUpsertStep(JobRepository jobRepository,
                                         PlatformTransactionManager transactionManager,
                                         Tasklet accountBalanceUpsertTasklet) {
        return new StepBuilder("accountBalanceUpsertStep", jobRepository)
                .tasklet(accountBalanceUpsertTasklet, transactionManager)
                .build();
    }

    @Bean
    public Job monthlyInterestJob(JobRepository jobRepository,
                                  Step monthlyInterestCleanupStep,
                                  Step monthlyInterestStep,
                                  Step accountBalanceUpsertStep) {
        return new JobBuilder(JOB_NAME, jobRepository)
                .start(monthlyInterestCleanupStep)
                .next(monthlyInterestStep)
                .next(accountBalanceUpsertStep)
                .build();
    }
}
