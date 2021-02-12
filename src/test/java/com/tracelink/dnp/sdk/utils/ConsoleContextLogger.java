package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.apache.commons.compress.utils.Lists;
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
    public String getName() {
        return name;
    }

    @Override
    public String getLicensePlate() {
        return licensePlate;
    }

    @Override
    public void addContextParam(String key, String value) {

    }

    @Override
    public void removeContextParam(String key) {

    }

    @Override
    public ContextLogger createChildLogger() {
        return this;
    }

    @Override
    public boolean isTraceEnabled() {
        return true;
    }

    @Override
    public void trace(String format) {
        out(LogLevel.TRACE, format);
    }

    @Override
    public void trace(String format, Object obj) {
        out(LogLevel.TRACE, format, obj);
    }

    @Override
    public void trace(String format, Object obj, Object obj1) {
        out(LogLevel.TRACE, format, obj, obj1);
    }

    @Override
    public void trace(String format, Object... objects) {
        out(LogLevel.TRACE, format, objects);
    }

    @Override
    public void trace(String format, Throwable throwable) {
        out(LogLevel.TRACE, format, throwable);
    }

    @Override
    public boolean isDebugEnabled() {
        return true;
    }

    @Override
    public void debug(String format) {
        out(LogLevel.DEBUG, format);
    }

    @Override
    public void debug(String format, Object obj) {
        out(LogLevel.DEBUG, format, obj);
    }

    @Override
    public void debug(String format, Object obj, Object obj1) {
        out(LogLevel.DEBUG, format, obj, obj1);
    }

    @Override
    public void debug(String format, Object... objects) {
        out(LogLevel.DEBUG, format, objects);
    }

    @Override
    public void debug(String format, Throwable throwable) {
        out(LogLevel.DEBUG, format, throwable);
    }

    @Override
    public boolean isInfoEnabled() {
        return true;
    }

    @Override
    public void info(String format) {
        out(LogLevel.INFO, format);
    }

    @Override
    public void info(String format, Object obj) {
        out(LogLevel.INFO, format, obj);
    }

    @Override
    public void info(String format, Object obj, Object obj1) {
        out(LogLevel.INFO, format, obj, obj1);
    }

    @Override
    public void info(String format, Object... objects) {
        out(LogLevel.INFO, format, objects);
    }

    @Override
    public void info(String format, Throwable throwable) {
        out(LogLevel.INFO, format, throwable);
    }

    @Override
    public boolean isWarnEnabled() {
        return true;
    }

    @Override
    public void warn(String format) {
        err(LogLevel.WARN, format);
    }

    @Override
    public void warn(String format, Object obj) {
        err(LogLevel.WARN, format, obj);
    }

    @Override
    public void warn(String format, Object... objects) {
        err(LogLevel.WARN, format, objects);
    }

    @Override
    public void warn(String format, Object obj, Object obj1) {
        err(LogLevel.WARN, format, obj, obj1);
    }

    @Override
    public void warn(String format, Throwable throwable) {
        err(LogLevel.WARN, format, throwable);
    }

    @Override
    public boolean isErrorEnabled() {
        return true;
    }

    @Override
    public void error(String format) {
        err(LogLevel.ERROR, format);
    }

    @Override
    public void error(String format, Object obj) {
        err(LogLevel.ERROR, format, obj);
    }

    @Override
    public void error(String format, Object obj, Object obj1) {
        err(LogLevel.ERROR, format, obj, obj1);
    }

    @Override
    public void error(String format, Object... objects) {
        err(LogLevel.ERROR, format, objects);
    }

    @Override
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
