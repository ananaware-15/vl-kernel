package com.tracelink.dnp.sdk.context.logging.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.graalvm.polyglot.HostAccess;

import java.util.function.Supplier;

public class ContextLoggerJs implements ContextLogger {

    private final ContextLogger delegate;

    public ContextLoggerJs(ContextLogger delegate) {
        this.delegate = delegate;
    }

    @Override
    @HostAccess.Export
    public String getName() {
        return delegate.getName();
    }

    @Override
    @HostAccess.Export
    public String getLicensePlate() {
        return delegate.getLicensePlate();
    }

    @Override
    @HostAccess.Export
    public void addContextParam(String key, String value) {
        delegate.addContextParam(key, value);
    }

    @Override
    @HostAccess.Export
    public void removeContextParam(String key) {
        delegate.removeContextParam(key);
    }

    @Override
    @HostAccess.Export
    public ContextLogger createChildLogger() {
        return new ContextLoggerJs(delegate.createChildLogger());
    }

    @Override
    public ContextLogger createChildLogger(String childName) {
        return null;
    }

    @Override
    @HostAccess.Export
    public ContextLogger createChildLogger(String childName) {
        return new ContextLoggerJs(delegate.createChildLogger(childName));
    }

    @Override
    @HostAccess.Export
    public boolean isTraceEnabled() {
        return delegate.isTraceEnabled();
    }

    @Override
    @HostAccess.Export
    public void trace(String msg) {
        delegate.trace(msg);
    }

    @Override
    @HostAccess.Export
    public void trace(String format, Object arg) {
        delegate.trace(format, arg);
    }

    @Override
    @HostAccess.Export
    public void trace(String format, Object arg1, Object arg2) {
        delegate.trace(format, arg1, arg2);
    }

    @Override
    @HostAccess.Export
    public void trace(String format, Object... args) {
        delegate.trace(format, args);
    }

    @Override
    @HostAccess.Export
    public void trace(String msg, Throwable throwable) {
        delegate.trace(msg, throwable);
    }

    @Override
    @HostAccess.Export
    public void trace(Supplier<String> msgSupplier) {
        delegate.trace(msgSupplier);
    }

    @Override
    @HostAccess.Export
    public void trace(Supplier<String> msgSupplier, Throwable throwable) {
        delegate.trace(msgSupplier, throwable);
    }

    @Override
    @HostAccess.Export
    public boolean isDebugEnabled() {
        return delegate.isDebugEnabled();
    }

    @Override
    @HostAccess.Export
    public void debug(String msg) {
        delegate.debug(msg);
    }

    @Override
    @HostAccess.Export
    public void debug(String format, Object arg) {
        delegate.debug(format, arg);
    }

    @Override
    @HostAccess.Export
    public void debug(String format, Object arg1, Object arg2) {
        delegate.debug(format, arg1, arg2);
    }

    @Override
    @HostAccess.Export
    public void debug(String format, Object... args) {
        delegate.debug(format, args);
    }

    @Override
    @HostAccess.Export
    public void debug(String msg, Throwable throwable) {
        delegate.debug(msg, throwable);
    }

    @Override
    @HostAccess.Export
    public void debug(Supplier<String> msgSupplier) {
        delegate.debug(msgSupplier);
    }

    @Override
    @HostAccess.Export
    public void debug(Supplier<String> msgSupplier, Throwable throwable) {
        delegate.debug(msgSupplier, throwable);
    }

    @Override
    @HostAccess.Export
    public boolean isInfoEnabled() {
        return delegate.isInfoEnabled();
    }

    @Override
    @HostAccess.Export
    public void info(String msg) {
        delegate.info(msg);
    }

    @Override
    @HostAccess.Export
    public void info(String format, Object arg) {
        delegate.info(format, arg);
    }

    @Override
    @HostAccess.Export
    public void info(String format, Object arg1, Object arg2) {
        delegate.info(format, arg1, arg2);
    }

    @Override
    @HostAccess.Export
    public void info(String format, Object... args) {
        delegate.info(format, args);
    }

    @Override
    @HostAccess.Export
    public void info(String msg, Throwable throwable) {
        delegate.info(msg, throwable);
    }

    @Override
    @HostAccess.Export
    public void info(Supplier<String> msgSupplier) {
        delegate.info(msgSupplier);
    }

    @Override
    @HostAccess.Export
    public void info(Supplier<String> msgSupplier, Throwable throwable) {
        delegate.info(msgSupplier, throwable);
    }

    @Override
    @HostAccess.Export
    public boolean isWarnEnabled() {
        return delegate.isWarnEnabled();
    }

    @Override
    @HostAccess.Export
    public void warn(String msg) {
        delegate.warn(msg);
    }

    @Override
    @HostAccess.Export
    public void warn(String format, Object arg) {
        delegate.warn(format, arg);
    }

    @Override
    @HostAccess.Export
    public void warn(String format, Object... args) {
        delegate.warn(format, args);
    }

    @Override
    @HostAccess.Export
    public void warn(String format, Object arg1, Object arg2) {
        delegate.warn(format, arg1, arg2);
    }

    @Override
    @HostAccess.Export
    public void warn(String msg, Throwable throwable) {
        delegate.warn(msg, throwable);
    }

    @Override
    @HostAccess.Export
    public void warn(Supplier<String> msgSupplier) {
        delegate.warn(msgSupplier);
    }

    @Override
    @HostAccess.Export
    public void warn(Supplier<String> msgSupplier, Throwable throwable) {
        delegate.warn(msgSupplier, throwable);
    }

    @Override
    @HostAccess.Export
    public boolean isErrorEnabled() {
        return delegate.isErrorEnabled();
    }

    @Override
    @HostAccess.Export
    public void error(String msg) {
        delegate.error(msg);
    }

    @Override
    @HostAccess.Export
    public void error(String format, Object arg) {
        delegate.error(format, arg);
    }

    @Override
    @HostAccess.Export
    public void error(String format, Object arg1, Object arg2) {
        delegate.error(format, arg1, arg2);
    }

    @Override
    @HostAccess.Export
    public void error(String format, Object... args) {
        delegate.error(format, args);
    }

    @Override
    @HostAccess.Export
    public void error(String msg, Throwable throwable) {
        delegate.error(msg, throwable);
    }
}
