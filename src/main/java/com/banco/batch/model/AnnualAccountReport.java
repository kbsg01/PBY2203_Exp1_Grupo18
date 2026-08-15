package com.banco.batch.model;

import java.math.BigDecimal;

public record AnnualAccountReport(Long cuentaId, long totalMovimientos, BigDecimal totalDepositos,
                                 BigDecimal totalRetiros, BigDecimal saldoNeto, String inputWeek) {
}
