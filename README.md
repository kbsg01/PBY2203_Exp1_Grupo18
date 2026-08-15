# Banco XYZ — Migración de procesos batch (Spring Batch)

Este proyecto reimplementa en **Spring Batch** tres procesos legacy del Banco XYZ que hoy corren sobre archivos CSV, aplicando validaciones, políticas de skip/retry y agregaciones para producir salidas de negocio auditables.

## Objetivo

Cubrir los tres procesos pedidos en [doc/instrucciones.md](doc/instrucciones.md):

1. **Reporte diario de transacciones** — detección de anomalías (montos, fechas, tipos, duplicados) + resumen agregado.
2. **Cálculo mensual de intereses** — aplica tasa sobre ahorro (5%) y préstamo (8%) + actualiza `saldo_final` por cuenta.
3. **Estados de cuenta anuales** — valida y compila movimientos por cuenta en un informe agregado para auditoría.

## Stack

- Java 17
- Spring Boot 3.3.3 (`spring-boot-starter-batch`, `spring-boot-starter-jdbc`)
- Spring Batch 5 con `ItemReader` / `ItemProcessor` / `JdbcBatchItemWriter` + `Tasklet` de agregación
- Tolerancia a fallos con `SkipPolicy`, `RetryPolicy` y `SkipListener`
- H2 en memoria (modo PostgreSQL) para persistencia
- Maven

## Estructura del código

```
src/main/java/com/banco/batch
├── BankBatchApplication.java          # entry point Spring Boot
├── BatchJobsConfiguration.java        # CommandLineRunner que dispara los 3 Jobs
├── config/
│   ├── DailyTransactionJobConfig.java # Job 1: reader → processor → writer → summary
│   ├── MonthlyInterestJobConfig.java  # Job 2: reader → processor → writer → upsert cuentas
│   └── AnnualStatementJobConfig.java  # Job 3: reader → processor → writer → informe anual
├── model/                              # records de entrada (DailyTransaction, MonthlyInterestRecord, AnnualAccountRecord)
│                                       # y salida (Alert, Result, Summary, Report)
└── shared/
    ├── DateParser.java                 # multi-formato: ISO, yyyy/MM/dd, dd-MM-yyyy, dd/MM/yyyy
    └── BatchSkipListener.java          # loguea filas descartadas por skip

src/main/resources
├── application.properties              # H2, input.week por defecto, batch job auto-run deshabilitado
└── schema.sql                          # DDL de tablas de negocio (BATCH_* las crea Spring solo)

data/semana_{1,2,3}/                    # CSVs de entrada
```

## Requisitos

- Java 17+
- Maven 3.9+

## Ejecución

```bash
# semana por defecto (semana_1)
mvn spring-boot:run

# apuntar a otra semana
mvn spring-boot:run -Dspring-boot.run.arguments="--input.week=semana_3"

# empaquetar
mvn clean package
```

Al arrancar, el `CommandLineRunner` lanza los 3 Jobs en secuencia con `week` como `JobParameter`:

```
Job ejecutado: dailyTransactionJob -> COMPLETED
Job ejecutado: monthlyInterestJob  -> COMPLETED
Job ejecutado: annualStatementJob  -> COMPLETED
```

## Tests

```bash
mvn test
```

- `BatchJobsConfigurationTest` — context load + un test por Job verificando `ExitStatus.COMPLETED` y las tablas de negocio.
- `Semana3IntegrationTest` — procesa las ~1000 filas de `semana_3` con anomalías, verifica que los skip no aborten el Job.
- `EvidenceDumpTest` — corre el pipeline sobre semana_1 y semana_3 e imprime el contenido de las tablas (útil para regenerar la sección de evidencia).

## Base de datos

H2 en memoria. Cada Job es **idempotente por semana**: un `cleanupStep` previo borra filas del mismo `input_week` antes de reescribirlas, para que reejecutar produzca resultados consistentes.

Consola web: <http://localhost:8080/h2-console>
JDBC: `jdbc:h2:mem:bankdb` — user `sa` — sin contraseña.

Tablas de negocio (en `src/main/resources/schema.sql`):

| Tabla | Contenido |
| --- | --- |
| `daily_transaction_alerts` | una fila por transacción leída con `anomaly_type` (`VALID`, `NEGATIVE_OR_ZERO_AMOUNT`, `INVALID_DATE`, `INVALID_TYPE`, `DUPLICATE_ID`) |
| `daily_transaction_summary` | una fila-resumen por corrida (totales por tipo, montos agregados) |
| `monthly_interest_results` | cálculo de intereses por cuenta con `status` (`PROCESSED`, `INVALID`) |
| `cuentas` | tabla dimensional con `saldo_final` actualizado (MERGE por `account_id`) |
| `annual_account_summary` | movimientos anuales validados fila-a-fila |
| `annual_account_report` | agregación por `cuenta_id`: movimientos, depósitos, retiros, saldo neto |

## Manejo de errores

- Cada Step chunk-oriented aplica `.faultTolerant().skip(FlatFileParseException).skip(NumberFormatException).skip(IllegalArgumentException).skipLimit(500).retry(TransientDataAccessException).retryLimit(3)`.
- `BatchSkipListener` loguea cada fila descartada (útil para diagnosticar CSVs mal formados sin abortar la corrida).
- Los `ItemProcessor` marcan filas defectuosas con `status = INVALID` o `anomaly_type != VALID` en vez de descartarlas silenciosamente — quedan visibles en las tablas de negocio.
- El `DateParser` compartido intenta 4 formatos comunes antes de invalidar la fecha.

## Evidencia de ejecución

Salida real capturada con `EvidenceDumpTest` corriendo el pipeline sobre **semana_1** (10 filas curadas) y **semana_3** (1000 filas con anomalías):

### Anomalías detectadas (semana_1)

| anomaly_type | total |
| --- | --- |
| NEGATIVE_OR_ZERO_AMOUNT | 2 |
| VALID | 8 |

### Resumen diario (`daily_transaction_summary`)

| input_week | leídas | válidas | inválidas | débito | crédito | monto débito | monto crédito |
| --- | --- | --- | --- | --- | --- | --- | --- |
| semana_1 | 10 | 8 | 2 | 4 | 4 | 5.400,00 | 4.500,00 |
| semana_3 | 1000 | 401 | 599 | 202 | 199 | 268.000,00 | 259.000,00 |

### Cuentas con `saldo_final` actualizado (`cuentas`, muestra)

| account_id | nombre | tipo | saldo_final |
| --- | --- | --- | --- |
| 101 | Diana Prince | ahorro | 8.400,00 |
| 102 | Jane Smith | prestamo | 8.640,00 |
| 103 | Bob Johnson | prestamo | 12.960,00 |
| 105 | Diana Prince | prestamo | 10.800,00 |
| … | | | |

### Informe anual por cuenta (`annual_account_report`, semana_1)

| cuenta_id | movimientos | depósitos | retiros | saldo neto |
| --- | --- | --- | --- | --- |
| 101 | 2 | 1.000,00 | -500,00 | 1.500,00 |
| 102 | 1 | 1.500,00 | 0,00 | 1.500,00 |
| 103 | 1 | 2.000,00 | 0,00 | 2.000,00 |
| 105 | 1 | 2.500,00 | 0,00 | 2.500,00 |

### Anomalías detectadas en `semana_3` (top 4)

| anomaly_type | total |
| --- | --- |
| VALID | 401 |
| NEGATIVE_OR_ZERO_AMOUNT | 327 |
| INVALID_TYPE | 230 |
| INVALID_DATE | 42 |

De las 1000 filas de `semana_3` **ninguna aborta el Job**: 599 se marcan como anomalías y quedan en `daily_transaction_alerts` para análisis. El resumen se genera correctamente.

Para regenerar esta evidencia con datos actualizados:

```bash
mvn test -Dtest=EvidenceDumpTest
```
