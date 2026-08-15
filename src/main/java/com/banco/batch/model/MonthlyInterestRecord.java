package com.banco.batch.model;

import java.math.BigDecimal;

public record MonthlyInterestRecord(Long cuentaId, String nombre, BigDecimal saldo, Integer edad, String tipo) {
}
