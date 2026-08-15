package com.banco.batch;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = "input.week=semana_1")
class EvidenceDumpTest {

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
    void dumpEvidenceForReadme() throws Exception {
        run(dailyTransactionJob, "semana_1");
        run(monthlyInterestJob, "semana_1");
        run(annualStatementJob, "semana_1");
        run(dailyTransactionJob, "semana_3");
        run(monthlyInterestJob, "semana_3");
        run(annualStatementJob, "semana_3");

        System.out.println();
        System.out.println("### EVIDENCIA ###");
        dump("Anomalías (semana_1)",
                "SELECT anomaly_type, COUNT(*) AS total FROM daily_transaction_alerts "
                        + "WHERE input_week = 'semana_1' GROUP BY anomaly_type ORDER BY anomaly_type");
        dump("Resumen diario",
                "SELECT input_week, total_leidas, total_validas, total_invalidas, total_debito, total_credito, "
                        + "monto_debito, monto_credito FROM daily_transaction_summary ORDER BY input_week, id");
        dump("Cuentas (saldo_final actualizado)",
                "SELECT account_id, nombre, tipo, saldo_final FROM cuentas ORDER BY account_id");
        dump("Informe anual por cuenta (semana_1)",
                "SELECT cuenta_id, total_movimientos, total_depositos, total_retiros, saldo_neto "
                        + "FROM annual_account_report WHERE input_week = 'semana_1' ORDER BY cuenta_id");
        dump("Anomalías (semana_3, top 6)",
                "SELECT anomaly_type, COUNT(*) AS total FROM daily_transaction_alerts "
                        + "WHERE input_week = 'semana_3' GROUP BY anomaly_type ORDER BY total DESC LIMIT 6");
    }

    private void run(Job job, String week) throws Exception {
        jobLauncher.run(job, new JobParametersBuilder()
                .addLong("timestamp", System.nanoTime())
                .addString("week", week)
                .toJobParameters());
    }

    private void dump(String title, String sql) {
        List<Map<String, Object>> rows = jdbcTemplate.queryForList(sql);
        System.out.println();
        System.out.println("-- " + title + " --");
        rows.forEach(row -> System.out.println("  " + row));
    }
}
