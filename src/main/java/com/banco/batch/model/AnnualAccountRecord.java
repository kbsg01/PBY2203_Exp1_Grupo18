package com.banco.batch.model;

import java.math.BigDecimal;

public record AnnualAccountRecord(Long cuentaId, String fecha, String transaccion, BigDecimal monto, String descripcion) {
}
