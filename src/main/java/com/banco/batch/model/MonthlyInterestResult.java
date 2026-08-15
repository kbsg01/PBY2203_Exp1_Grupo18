package com.banco.batch.model;

import java.math.BigDecimal;

public record MonthlyInterestResult(Long accountId, String nombre, String tipo, BigDecimal balance,
                                   BigDecimal interestRate, BigDecimal interestAmount, BigDecimal finalBalance,
                                   String processedMonth, String status, String inputWeek) {
}
