package com.banco.batch.model;

import java.math.BigDecimal;

public record AnnualAccountSummary(Long cuentaId, String fecha, String transaccion, BigDecimal monto,
                                  String descripcion, String status, String inputWeek) {
}
