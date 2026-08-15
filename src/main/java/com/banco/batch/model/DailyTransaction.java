package com.banco.batch.model;

import java.math.BigDecimal;

public record DailyTransaction(Long id, String fecha, BigDecimal monto, String tipo) {
}
