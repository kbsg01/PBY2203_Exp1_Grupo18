package com.banco.batch.model;

import java.math.BigDecimal;

public record DailyTransactionAlert(Long transactionId, String fecha, BigDecimal monto, String tipo,
                                  String anomalyType, String message, String inputWeek) {
}
