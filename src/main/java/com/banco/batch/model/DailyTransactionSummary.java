package com.banco.batch.model;

import java.math.BigDecimal;

public record DailyTransactionSummary(String inputWeek, long totalLeidas, long totalValidas, long totalInvalidas,
                                     long totalDebito, long totalCredito, BigDecimal montoDebito, BigDecimal montoCredito) {
}
