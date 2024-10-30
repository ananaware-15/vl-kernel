package com.tracelink.dnp.sdk.context.logging.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.polyglot.js.JavaScriptErrorUtils;
import com.tracelink.dnp.sdk.logging.DnpLoggerImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsAny;
import com.tracelink.dnp.sdk.models.js.JsError;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;

@JsClass(displayName = "ContextLogger")
public class ContextLoggerJs implements ContextLogger {

    private final ContextLogger delegate;
    private final Consumer<Pair<String, String>> setLoggingClassNameAndMethodName;

    /**
     * Create a new instance of {@link ContextLoggerJs} with the given delegate.
     *
     * @param delegate - The delegate logger
     */
    public ContextLoggerJs(ContextLogger delegate) {
        this.delegate = delegate;
        if (delegate instanceof DnpLoggerImpl) {
            setLoggingClassNameAndMethodName = ((DnpLoggerImpl) delegate)::setLoggingClassNameAndMethodName;
        } else if (delegate instanceof ContextLoggerJs) {
            setLoggingClassNameAndMethodName = ((ContextLoggerJs) delegate).setLoggingClassNameAndMethodName;
        } else {
            setLoggingClassNameAndMethodName = (pair) -> { /* do nothing */ };
        }
    }

    @Override
    @JsFunction(description = "Get the logger name",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Logger name"))
    @HostAccess.Export
    public String getName() {
        return delegate.getName();
    }

    @Override
    @JsFunction(description = "Get the logging license plate",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "License plate"))
    @HostAccess.Export
    public String getLicensePlate() {
        return delegate.getLicensePlate();
    }

    @Override
    @JsFunction(description = "Add a logging context parameter",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "key",
                            description = "Parameter key"),
                    @JsParameter(type = String.class,
                            name = "value",
                            description = "Parameter value")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    @Deprecated(since = "2.50.0", forRemoval = true)
    public void addContextParam(String key, String value) {
        delegate.addContextParam(key, value);
    }

    @Override
    @JsFunction(description = "Remove a logging context parameter",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "key",
                            description = "Parameter key")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    @Deprecated(since = "2.50.0", forRemoval = true)
    public void removeContextParam(String key) {
        delegate.removeContextParam(key);
    }

    @Override
    @JsFunction(description = "Add or overwrite a business context parameter",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "attributeName",
                            description = "Attribute name to appear in business context log"),
                    @JsParameter(type = String.class,
                            name = "attributeValue",
                            description = "Attribute value to appear in business context log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void addBusinessContext(String attributeName, String attributeValue) {
        delegate.addBusinessContext(attributeName, attributeValue);
    }

    @Override
    @JsFunction(description = "Add or overwrite business context parameters",
            parameters = {
                    @JsParameter(type = GenericTLObject.class,
                            name = "keyValuePairsForLogging",
                            description = "Business Context parameters to appear in logs")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void addBusinessContext(Map<String, String> keyValuePairsForLogging) {
        delegate.addBusinessContext(keyValuePairsForLogging);
    }

    @Override
    @JsFunction(description = "Remove a business context parameter for given key.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "attributeName",
                            description = "Attribute name to remove from business context")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void removeBusinessContext(String attributeName) {
        delegate.removeBusinessContext(attributeName);
    }

    @Override
    @JsFunction(description = "Remove business context parameters for given keys.",
            parameters = {
                    @JsParameter(type = String.class,
                            isArray = true,
                            name = "attributeList",
                            description = "List of attribute names to remove from business context")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public  void removeBusinessContext(List<String> attributeList) {
        delegate.removeBusinessContext(attributeList);
    }

    @Override
    @JsFunction(description = "Remove all business context parameters for current event.",
            parameters = {},
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public  void clearBusinessContext() {
        delegate.clearBusinessContext();
    }

    @Override
    @JsFunction(description = "Get business context parameters for current event.",
            parameters = {},
            returnType = @JsReturnType(type = GenericTLObject.class,
                    description = "<Key, Value> pairs of Business Context parameters"))
    @HostAccess.Export
    public Map<String, String> getBusinessContext() {
        return delegate.getBusinessContext();
    }

    @Override
    @JsFunction(description = "Create a child logger",
            parameters = {},
            returnType = @JsReturnType(type = ContextLoggerJs.class))
    @HostAccess.Export
    public ContextLogger createChildLogger() {
        return new ContextLoggerJs(delegate.createChildLogger());
    }

    @Override
    @JsFunction(description = "Create a child logger",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "childName",
                            description = "Name of the child logger")
            },
            returnType = @JsReturnType(type = ContextLoggerJs.class))
    @HostAccess.Export
    public ContextLogger createChildLogger(String childName) {
        return new ContextLoggerJs(delegate.createChildLogger(childName));
    }

    @Override
    @JsFunction(description = "Is the logger instance enabled for the TRACE level?",
            parameters = {},
            returnType = @JsReturnType(type = Boolean.class))
    @HostAccess.Export
    public boolean isTraceEnabled() {
        return delegate.isTraceEnabled();
    }

    @Override
    @JsFunction(description = "Log a message at TRACE level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "Message to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void trace(String msg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.trace(msg);
    }

    @Override
    @JsFunction(description = "Log a message at TRACE level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void trace(String format, Object arg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.trace(format, arg);
    }

    @Override
    @JsFunction(description = "Log a message at TRACE level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg1",
                            description = "Argument referenced by the format specifier in the format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg2",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void trace(String format, Object arg1, Object arg2) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.trace(format, arg1, arg2);
    }

    @Override
    @JsFunction(description = "Log a message at TRACE level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "args",
                            isArray = true,
                            description = "Arguments referenced by the format specifiers in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void trace(String format, Object... args) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.trace(format, args);
    }

    @Override
    @JsFunction(description = "Log a message and Error at TRACE level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "The message to log"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The Error to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void trace(String msg, Throwable throwable) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.trace(msg, throwable);
    }

    @Override
    @JsFunction(description =
            "Log a message at TRACE level by invoking the given supplier only if TRACE logging is enabled.",
            parameters = {
                    @JsParameter(type = LogMessageSupplier.class,
                            name = "messageSupplier",
                            description = "Log message supplier")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void trace(Supplier<String> msgSupplier) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.trace(msgSupplier);
    }

    @Override
    @JsFunction(description =
            "Log a message with Error at TRACE level by invoking the given supplier only if TRACE logging is enabled.",
            parameters = {
                    @JsParameter(type = LogMessageSupplier.class,
                            name = "messageSupplier",
                            description = "Log message supplier"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The Error to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void trace(Supplier<String> msgSupplier, Throwable throwable) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.trace(msgSupplier, throwable);
    }

    @Override
    @JsFunction(description = "Is the logger instance enabled for the DEBUG level?",
            parameters = {},
            returnType = @JsReturnType(type = Boolean.class))
    @HostAccess.Export
    public boolean isDebugEnabled() {
        return delegate.isDebugEnabled();
    }

    @Override
    @JsFunction(description = "Log a message at DEBUG level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "Message to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void debug(String msg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.debug(msg);
    }

    @Override
    @JsFunction(description = "Log a message at DEBUG level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void debug(String format, Object arg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.debug(format, arg);
    }

    @Override
    @JsFunction(description = "Log a message at DEBUG level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg1",
                            description = "Argument referenced by the format specifier in the format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg2",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void debug(String format, Object arg1, Object arg2) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.debug(format, arg1, arg2);
    }

    @Override
    @JsFunction(description = "Log a message at DEBUG level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "args",
                            isArray = true,
                            description = "Arguments referenced by the format specifiers in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void debug(String format, Object... args) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.debug(format, args);
    }

    @Override
    @JsFunction(description = "Log a message and Error at INFO level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "The message to log"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The Error to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void debug(String msg, Throwable throwable) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.debug(msg, throwable);
    }

    @Override
    @JsFunction(description =
            "Log a message at DEBUG level by invoking the given supplier only if DEBUG logging is enabled.",
            parameters = {
                    @JsParameter(type = LogMessageSupplier.class,
                            name = "messageSupplier",
                            description = "Log message supplier")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void debug(Supplier<String> msgSupplier) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.debug(msgSupplier);
    }

    @Override
    @JsFunction(description =
            "Log a message with Error at DEBUG level by invoking the given supplier only if DEBUG logging is enabled.",
            parameters = {
                    @JsParameter(type = LogMessageSupplier.class,
                            name = "messageSupplier",
                            description = "Log message supplier"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The Error to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void debug(Supplier<String> msgSupplier, Throwable throwable) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.debug(msgSupplier, throwable);
    }

    @Override
    @JsFunction(description = "Is the logger instance enabled for the INFO level?",
            parameters = {},
            returnType = @JsReturnType(type = Boolean.class))
    @HostAccess.Export
    public boolean isInfoEnabled() {
        return delegate.isInfoEnabled();
    }

    @Override
    @JsFunction(description = "Log a message at INFO level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "Message to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void info(String msg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.info(msg);
    }

    @Override
    @JsFunction(description = "Log a message at INFO level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void info(String format, Object arg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.info(format, arg);
    }

    @Override
    @JsFunction(description = "Log a message at INFO level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg1",
                            description = "Argument referenced by the format specifier in the format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg2",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void info(String format, Object arg1, Object arg2) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.info(format, arg1, arg2);
    }

    @Override
    @JsFunction(description = "Log a message at INFO level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "args",
                            isArray = true,
                            description = "Arguments referenced by the format specifiers in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void info(String format, Object... args) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.info(format, args);
    }

    @Override
    @JsFunction(description = "Log a message and Error at INFO level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "The message to log"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The Error to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void info(String msg, Throwable throwable) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.info(msg, throwable);
    }

    @Override
    @JsFunction(description =
            "Log a message at INFO level by invoking the given supplier only if INFO logging is enabled.",
            parameters = {
                    @JsParameter(type = LogMessageSupplier.class,
                            name = "messageSupplier",
                            description = "Log message supplier")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void info(Supplier<String> msgSupplier) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.info(msgSupplier);
    }

    @Override
    @JsFunction(description =
            "Log a message with Error at INFO level by invoking the given supplier only if INFO logging is enabled.",
            parameters = {
                    @JsParameter(type = LogMessageSupplier.class,
                            name = "messageSupplier",
                            description = "Log message supplier"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The Error to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void info(Supplier<String> msgSupplier, Throwable throwable) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.info(msgSupplier, throwable);
    }

    @Override
    @JsFunction(description = "Is the logger instance enabled for the WARN level?",
            parameters = {},
            returnType = @JsReturnType(type = Boolean.class))
    @HostAccess.Export
    public boolean isWarnEnabled() {
        return delegate.isWarnEnabled();
    }

    @Override
    @JsFunction(description = "Log a message at WARN level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "Message to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void warn(String msg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.warn(msg);
    }

    @Override
    @JsFunction(description = "Log a message at WARN level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void warn(String format, Object arg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.warn(format, arg);
    }

    @Override
    @JsFunction(description = "Log a message at WARN level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg1",
                            description = "Argument referenced by the format specifier in the format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg2",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void warn(String format, Object... args) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.warn(format, args);
    }

    @Override
    @JsFunction(description = "Log a message at WARN level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "args",
                            isArray = true,
                            description = "Arguments referenced by the format specifiers in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void warn(String format, Object arg1, Object arg2) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.warn(format, arg1, arg2);
    }

    @Override
    @JsFunction(description = "Log a message and Error at WARN level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "The message to log"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The Error to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void warn(String msg, Throwable throwable) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.warn(msg, throwable);
    }

    @Override
    @JsFunction(description =
            "Log a message at WARN level by invoking the given supplier only if WARN logging is enabled.",
            parameters = {
                    @JsParameter(type = LogMessageSupplier.class,
                            name = "messageSupplier",
                            description = "Log message supplier")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void warn(Supplier<String> msgSupplier) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.warn(msgSupplier);
    }

    @Override
    @JsFunction(description =
            "Log a message with Error at WARN level by invoking the given supplier only if WARN logging is enabled.",
            parameters = {
                    @JsParameter(type = LogMessageSupplier.class,
                            name = "messageSupplier",
                            description = "Log message supplier"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The Error to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void warn(Supplier<String> msgSupplier, Throwable throwable) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.warn(msgSupplier, throwable);
    }

    @Override
    @JsFunction(description = "Is the logger instance enabled for the ERROR level?",
            parameters = {},
            returnType = @JsReturnType(type = Boolean.class))
    @HostAccess.Export
    public boolean isErrorEnabled() {
        return delegate.isErrorEnabled();
    }

    @Override
    @JsFunction(description = "Log a message at ERROR level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "Message to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void error(String msg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.error(msg);
    }

    @Override
    @JsFunction(description = "Log a message at ERROR level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void error(String format, Object arg) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.error(format, arg);
    }

    @Override
    @JsFunction(description = "Log a message at ERROR level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg1",
                            description = "Argument referenced by the format specifier in the format string"),
                    @JsParameter(type = JsAny.class,
                            name = "arg2",
                            description = "Argument referenced by the format specifier in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void error(String format, Object arg1, Object arg2) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.error(format, arg1, arg2);
    }

    @Override
    @JsFunction(description = "Log a message at ERROR level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "format",
                            description = "A format string"),
                    @JsParameter(type = JsAny.class,
                            name = "args",
                            isArray = true,
                            description = "Arguments referenced by the format specifiers in the format string")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void error(String format, Object... args) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.error(format, args);
    }

    @Override
    @JsFunction(description = "Log a message and Error at ERROR level.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "message",
                            description = "The message to log"),
                    @JsParameter(type = JsError.class,
                            name = "error",
                            description = "The Error to log")
            },
            returnType = @JsReturnType(type = Void.class))
    @HostAccess.Export
    public void error(String msg, Throwable throwable) {
        setLoggingClassNameAndMethodName.accept(getLoggingClassAndMethod());
        delegate.error(msg, throwable);
    }

    private Pair<String, String> getLoggingClassAndMethod() {
        Pair<String, String> result = null;
        try {
            String jsStack = Context.getCurrent().eval("js", "new Error().stack").asString();
            var caller = Arrays.stream(jsStack.split("\n"))
                    .skip(1)
                    .filter(line -> !line.contains("at Unnamed"))
                    .findFirst();
            if (caller.isPresent()) {
                var element = JavaScriptErrorUtils.parseStackTraceElement(caller.get());
                result = Pair.of(element.getClassName(), element.getMethodName());
            }
        } catch (Exception e) {
            // Do nothing
        }
        return result;
    }

    @JsClass(displayName = "() => string")
    private static class LogMessageSupplier {
    }
}
