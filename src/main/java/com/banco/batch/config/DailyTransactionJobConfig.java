package com.banco.batch.config;

import java.math.BigDecimal;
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
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import com.banco.batch.model.DailyTransaction;
import com.banco.batch.model.DailyTransactionAlert;
import com.banco.batch.shared.BatchSkipListener;
import com.banco.batch.shared.DateParser;

@Configuration
public class DailyTransactionJobConfig {

    static final String JOB_NAME = "dailyTransactionJob";

    @Bean
    @StepScope
    public FlatFileItemReader<DailyTransaction> dailyTransactionReader(
            @Value("#{jobParameters['week']}") String week) {
        return new FlatFileItemReaderBuilder<DailyTransaction>()
                .name("dailyTransactionReader")
                .resource(new FileSystemResource("data/" + week + "/transacciones.csv"))
                .linesToSkip(1)
                .delimited()
                .names("id", "fecha", "monto", "tipo")
                .fieldSetMapper(fieldSet -> new DailyTransaction(
                        fieldSet.readLong("id"),
                        fieldSet.readString("fecha"),
                        fieldSet.readBigDecimal("monto"),
                        fieldSet.readString("tipo")))
                .build();
    }

    @Bean
    @StepScope
    public ItemProcessor<DailyTransaction, DailyTransactionAlert> dailyTransactionProcessor(
            @Value("#{jobParameters['week']}") String week) {
        Set<Long> seen = new HashSet<>();
        return item -> {
            if (item == null) {
                return null;
            }
            if (item.id() != null && !seen.add(item.id())) {
                return alert(item, "DUPLICATE_ID", "Registro duplicado", week);
            }
            if (item.monto() == null || item.monto().compareTo(BigDecimal.ZERO) <= 0) {
                return alert(item, "NEGATIVE_OR_ZERO_AMOUNT", "Monto inválido para la transacción", week);
            }
            if (DateParser.parse(item.fecha()).isEmpty()) {
                return alert(item, "INVALID_DATE", "Fecha no válida", week);
            }
            if (item.tipo() == null
                    || (!item.tipo().equalsIgnoreCase("debito") && !item.tipo().equalsIgnoreCase("credito"))) {
                return alert(item, "INVALID_TYPE", "Tipo de transacción no válido", week);
            }
            return alert(item, "VALID", "Transacción procesada correctamente", week);
        };
    }

    private DailyTransactionAlert alert(DailyTransaction item, String anomaly, String message, String week) {
        return new DailyTransactionAlert(item.id(), item.fecha(), item.monto(), item.tipo(), anomaly, message, week);
    }

    @Bean
    public JdbcBatchItemWriter<DailyTransactionAlert> dailyTransactionWriter(DataSource dataSource) {
        JdbcBatchItemWriter<DailyTransactionAlert> writer = new JdbcBatchItemWriter<>();
        writer.setDataSource(dataSource);
        writer.setSql("INSERT INTO daily_transaction_alerts "
                + "(transaction_id, fecha, monto, tipo, anomaly_type, message, input_week) "
                + "VALUES (:transactionId, :fecha, :monto, :tipo, :anomalyType, :message, :inputWeek)");
        writer.setItemSqlParameterSourceProvider(new BeanPropertyItemSqlParameterSourceProvider<>());
        return writer;
    }

    @Bean
    public Step dailyTransactionStep(JobRepository jobRepository,
                                     PlatformTransactionManager transactionManager,
                                     FlatFileItemReader<DailyTransaction> dailyTransactionReader,
                                     ItemProcessor<DailyTransaction, DailyTransactionAlert> dailyTransactionProcessor,
                                     JdbcBatchItemWriter<DailyTransactionAlert> dailyTransactionWriter) {
        return new StepBuilder("dailyTransactionStep", jobRepository)
                .<DailyTransaction, DailyTransactionAlert>chunk(50, transactionManager)
                .reader(dailyTransactionReader)
                .processor(dailyTransactionProcessor)
                .writer(dailyTransactionWriter)
                .faultTolerant()
                .skip(FlatFileParseException.class)
                .skip(NumberFormatException.class)
                .skip(IllegalArgumentException.class)
                .skipLimit(500)
                .retry(org.springframework.dao.TransientDataAccessException.class)
                .retryLimit(3)
                .listener(new BatchSkipListener<DailyTransaction, DailyTransactionAlert>("dailyTransactionStep"))
                .build();
    }

    @Bean
    @StepScope
    public Tasklet dailyTransactionCleanupTasklet(JdbcTemplate jdbcTemplate, @Value("#{jobParameters['week']}") String week) {
        return (contribution, chunkContext) -> {
            jdbcTemplate.update("DELETE FROM daily_transaction_alerts WHERE input_week = ?", week);
            jdbcTemplate.update("DELETE FROM daily_transaction_summary WHERE input_week = ?", week);
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };
    }

    @Bean
    public Step dailyTransactionCleanupStep(JobRepository jobRepository,
                                            PlatformTransactionManager transactionManager,
                                            Tasklet dailyTransactionCleanupTasklet) {
        return new StepBuilder("dailyTransactionCleanupStep", jobRepository)
                .tasklet(dailyTransactionCleanupTasklet, transactionManager)
                .build();
    }

    @Bean
    @StepScope
    public Tasklet dailyTransactionSummaryTasklet(JdbcTemplate jdbcTemplate, @Value("#{jobParameters['week']}") String week) {
        return (contribution, chunkContext) -> {
            Long totalLeidas = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM daily_transaction_alerts WHERE input_week = ?", Long.class, week);
            Long totalValidas = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM daily_transaction_alerts WHERE input_week = ? AND anomaly_type = 'VALID'",
                    Long.class, week);
            long total = totalLeidas == null ? 0L : totalLeidas;
            long validas = totalValidas == null ? 0L : totalValidas;
            long invalidas = total - validas;

            Long totalDebito = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM daily_transaction_alerts WHERE input_week = ? AND anomaly_type = 'VALID' AND LOWER(tipo) = 'debito'",
                    Long.class, week);
            Long totalCredito = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM daily_transaction_alerts WHERE input_week = ? AND anomaly_type = 'VALID' AND LOWER(tipo) = 'credito'",
                    Long.class, week);
            BigDecimal montoDebito = jdbcTemplate.queryForObject(
                    "SELECT COALESCE(SUM(monto),0) FROM daily_transaction_alerts WHERE input_week = ? AND anomaly_type = 'VALID' AND LOWER(tipo) = 'debito'",
                    BigDecimal.class, week);
            BigDecimal montoCredito = jdbcTemplate.queryForObject(
                    "SELECT COALESCE(SUM(monto),0) FROM daily_transaction_alerts WHERE input_week = ? AND anomaly_type = 'VALID' AND LOWER(tipo) = 'credito'",
                    BigDecimal.class, week);

            jdbcTemplate.update(
                    "INSERT INTO daily_transaction_summary "
                            + "(input_week, total_leidas, total_validas, total_invalidas, total_debito, total_credito, monto_debito, monto_credito) "
                            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    week, total, validas, invalidas,
                    totalDebito == null ? 0L : totalDebito,
                    totalCredito == null ? 0L : totalCredito,
                    montoDebito, montoCredito);
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };
    }

    @Bean
    public Step dailyTransactionSummaryStep(JobRepository jobRepository,
                                            PlatformTransactionManager transactionManager,
                                            Tasklet dailyTransactionSummaryTasklet) {
        return new StepBuilder("dailyTransactionSummaryStep", jobRepository)
                .tasklet(dailyTransactionSummaryTasklet, transactionManager)
                .build();
    }

    @Bean
    public Job dailyTransactionJob(JobRepository jobRepository,
                                   Step dailyTransactionCleanupStep,
                                   Step dailyTransactionStep,
                                   Step dailyTransactionSummaryStep) {
        return new JobBuilder(JOB_NAME, jobRepository)
                .start(dailyTransactionCleanupStep)
                .next(dailyTransactionStep)
                .next(dailyTransactionSummaryStep)
                .build();
    }
}
