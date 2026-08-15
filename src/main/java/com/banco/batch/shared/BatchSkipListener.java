package com.banco.batch.shared;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.SkipListener;

public class BatchSkipListener<T, S> implements SkipListener<T, S> {

    private static final Logger log = LoggerFactory.getLogger(BatchSkipListener.class);

    private final String stepName;

    public BatchSkipListener(String stepName) {
        this.stepName = stepName;
    }

    @Override
    public void onSkipInRead(Throwable t) {
        log.warn("[{}] Skip en lectura: {}", stepName, t.getMessage());
    }

    @Override
    public void onSkipInProcess(T item, Throwable t) {
        log.warn("[{}] Skip en procesamiento de {}: {}", stepName, item, t.getMessage());
    }

    @Override
    public void onSkipInWrite(S item, Throwable t) {
        log.warn("[{}] Skip en escritura de {}: {}", stepName, item, t.getMessage());
    }
}
