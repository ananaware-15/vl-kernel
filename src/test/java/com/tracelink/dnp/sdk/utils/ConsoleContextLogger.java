package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.apache.commons.compress.utils.Lists;
import org.graalvm.polyglot.HostAccess;
import org.testcontainers.shaded.org.apache.commons.lang.RandomStringUtils;
import org.testcontainers.shaded.org.apache.commons.lang.StringUtils;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

public class ConsoleContextLogger implements ContextLogger {

    private final String name;
    private final String licensePlate;

    public ConsoleContextLogger(Class<?> owner) {
        this(owner.getSimpleName());
    }

    public ConsoleContextLogger(String name) {
        this.name = name;
        this.licensePlate = RandomStringUtils.randomAlphabetic(6);
    }

    @Override
    @HostAccess.Export
    public String getName() {
        return name;
    }

    @Override
    @HostAccess.Export
    public String getLicensePlate() {
        return licensePlate;
    }

    @Override
    @HostAccess.Export
    public void addContextParam(String key, String value) {
    }

    @Override
    @HostAccess.Export
    public void removeContextParam(String key) {
    }

    @Override
    @HostAccess.Export
    public ContextLogger createChildLogger() {
        return this;
    }

    @Override
    @HostAccess.Export
    public boolean isTraceEnabled() {
        return true;
    }

    @Override
    @HostAccess.Export
    public void trace(String format) {
        out(LogLevel.TRACE, format);
    }

    @Override
    @HostAccess.Export
    public void trace(String format, Object obj) {
        out(LogLevel.TRACE, format, obj);
    }

    @Override
    @HostAccess.Export
    public void trace(String format, Object obj, Object obj1) {
        out(LogLevel.TRACE, format, obj, obj1);
    }

    @Override
    @HostAccess.Export
    public void trace(String format, Object... objects) {
        out(LogLevel.TRACE, format, objects);
    }

    @Override
    @HostAccess.Export
    public void trace(String format, Throwable throwable) {
        out(LogLevel.TRACE, format, throwable);
    }

    @Override
    @HostAccess.Export
    public boolean isDebugEnabled() {
        return true;
    }

    @Override
    @HostAccess.Export
    public void debug(String format) {
        out(LogLevel.DEBUG, format);
    }

    @Override
    @HostAccess.Export
    public void debug(String format, Object obj) {
        out(LogLevel.DEBUG, format, obj);
    }

    @Override
    @HostAccess.Export
    public void debug(String format, Object obj, Object obj1) {
        out(LogLevel.DEBUG, format, obj, obj1);
    }

    @Override
    @HostAccess.Export
    public void debug(String format, Object... objects) {
        out(LogLevel.DEBUG, format, objects);
    }

    @Override
    @HostAccess.Export
    public void debug(String format, Throwable throwable) {
        out(LogLevel.DEBUG, format, throwable);
    }

    @Override
    @HostAccess.Export
    public boolean isInfoEnabled() {
        return true;
    }

    @Override
    @HostAccess.Export
    public void info(String format) {
        out(LogLevel.INFO, format);
    }

    @Override
    @HostAccess.Export
    public void info(String format, Object obj) {
        out(LogLevel.INFO, format, obj);
    }

    @Override
    @HostAccess.Export
    public void info(String format, Object obj, Object obj1) {
        out(LogLevel.INFO, format, obj, obj1);
    }

    @Override
    @HostAccess.Export
    public void info(String format, Object... objects) {
        out(LogLevel.INFO, format, objects);
    }

    @Override
    @HostAccess.Export
    public void info(String format, Throwable throwable) {
        out(LogLevel.INFO, format, throwable);
    }

    @Override
    @HostAccess.Export
    public boolean isWarnEnabled() {
        return true;
    }

    @Override
    @HostAccess.Export
    public void warn(String format) {
        err(LogLevel.WARN, format);
    }

    @Override
    @HostAccess.Export
    public void warn(String format, Object obj) {
        err(LogLevel.WARN, format, obj);
    }

    @Override
    @HostAccess.Export
    public void warn(String format, Object... objects) {
        err(LogLevel.WARN, format, objects);
    }

    @Override
    @HostAccess.Export
    public void warn(String format, Object obj, Object obj1) {
        err(LogLevel.WARN, format, obj, obj1);
    }

    @Override
    @HostAccess.Export
    public void warn(String format, Throwable throwable) {
        err(LogLevel.WARN, format, throwable);
    }

    @Override
    @HostAccess.Export
    public boolean isErrorEnabled() {
        return true;
    }

    @Override
    @HostAccess.Export
    public void error(String format) {
        err(LogLevel.ERROR, format);
    }

    @Override
    @HostAccess.Export
    public void error(String format, Object obj) {
        err(LogLevel.ERROR, format, obj);
    }

    @Override
    @HostAccess.Export
    public void error(String format, Object obj, Object obj1) {
        err(LogLevel.ERROR, format, obj, obj1);
    }

    @Override
    @HostAccess.Export
    public void error(String format, Object... objects) {
        err(LogLevel.ERROR, format, objects);
    }

    @Override
    @HostAccess.Export
    public void error(String format, Throwable throwable) {
        err(LogLevel.ERROR, format, throwable);
    }

    private void out(LogLevel level, String format, Object... objects) {
        System.out.println(format(level, format, objects));
    }

    private void out(LogLevel level, String format, Throwable throwable) {
        System.out.println(format(level, format));
        throwable.printStackTrace(System.out);
    }

    private void err(LogLevel level, String format, Object... objects) {
        System.err.println(format(level, format, objects));
    }

    private void err(LogLevel level, String format, Throwable throwable) {
        System.err.println(format(level, format));
        throwable.printStackTrace(System.err);
    }

    private String format(LogLevel level, String format, Object... objects) {
        List<Object> params = Lists.newArrayList();
        params.add(System.currentTimeMillis());
        params.add(level.toString());

        if (Objects.nonNull(objects)) {
            params.addAll(Arrays.asList(objects));
        }

        return String.format("[%d] %s : " + format.replaceAll("\\{}", "%s"), params.toArray());
    }

    private enum LogLevel {
        TRACE,
        DEBUG,
        INFO,
        WARN,
        ERROR;

        @Override
        public String toString() {
            return StringUtils.rightPad(this.name(), 5);
        }
    }
}
