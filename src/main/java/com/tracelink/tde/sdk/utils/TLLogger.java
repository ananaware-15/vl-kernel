package com.tracelink.tde.sdk.utils;

import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

public class TLLogger extends com.tracelink.tde.api.TLLogger {

    private Logger vlogger;

    public TLLogger(Class loggerClass) {
        vlogger = LoggerFactory.getLogger(loggerClass);
    }

    @Override
    public void debug(String message, Object... objects) {
        vlogger.debug(message, objects);
    }

    @Override
    public boolean isDebugEnabled() {
        return vlogger.isDebugEnabled();
    }

    @Override
    public void info(String message, Object... objects) {
        vlogger.info(message, objects);
    }

    @Override
    public boolean isInfoEnabled() {
        return vlogger.isInfoEnabled();
    }

    @Override
    public void warn(String message, Object... objects) {
        vlogger.warn(message, objects);
    }

    @Override
    public boolean isWarnEnabled() {
        return vlogger.isWarnEnabled();
    }

    @Override
    public void error(String message, Object... objects) {
        vlogger.error(message, objects);
    }
}
