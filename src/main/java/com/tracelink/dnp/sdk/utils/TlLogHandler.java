package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Map;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;

public class TlLogHandler extends Handler {

    private final ContextLogger logger;
    private final Map<Level, Consumer<String>> logConsumer;

    /**
     * Construct the log handler.
     *
     * @param logger - Context logger to use
     */
    public TlLogHandler(ContextLogger logger) {
        this.logger = logger;
        this.logConsumer = Map.of(
                Level.SEVERE, logger::error,
                Level.WARNING, logger::warn,
                Level.INFO, logger::info,
                Level.FINE, logger::debug,
                Level.CONFIG, logger::debug
        );
    }

    /**
     * Publish the record to the log.
     *
     * @param record - Description of the log event
     */
    @Override
    public void publish(LogRecord record) {
        Try.ofNullable(logConsumer.get(record.getLevel()))
                .onSuccess(con -> con.accept(record.getMessage()))
                .onFailure(ex -> logger.trace(record.getMessage()));
    }

    @Override
    public void flush() {
        // Nothing to do
    }

    @Override
    public void close() {
        // Nothing to do
    }
}
