package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "CallStackEntry", description = "Information about an individual call stack entry")
public class CallStackEntryImpl implements CallStackEntry {

    private CallStackEntryType type;
    private String appName;
    private String eventTopic = StringUtils.EMPTY;
    private String messageType = StringUtils.EMPTY;
    private String messageService = StringUtils.EMPTY;

    @Override
    @JsFunction(description = "Get the stack entry type",
            parameters = {},
            returnType = @JsReturnType(type = JsCallStackEntryType.class, description = "Stack entry type"))
    @HostAccess.Export
    public CallStackEntryType type() {
        return type;
    }

    public CallStackEntryImpl withType(CallStackEntryType type) {
        this.type = type;
        return this;
    }

    @Override
    @JsFunction(description = "Get the application name of the entry",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Stack entry application name"))
    @HostAccess.Export
    public String appName() {
        return appName;
    }

    public CallStackEntryImpl withAppName(String appName) {
        this.appName = appName;
        return this;
    }

    @Override
    @JsFunction(description = "Get the event name of the entry (emtpy if stack entry type is MESSAGE)",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Stack entry event name"))
    @HostAccess.Export
    public String eventTopic() {
        return eventTopic;
    }

    public CallStackEntryImpl withEventTopic(String eventTopic) {
        this.eventTopic = eventTopic;
        return this;
    }

    @Override
    @JsFunction(description = "Get the message type of the entry (emtpy if stack entry type is EVENT)",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Stack entry message type"))
    @HostAccess.Export
    public String messageType() {
        return messageType;
    }

    public CallStackEntryImpl withMessageType(String messageType) {
        this.messageType = messageType;
        return this;
    }

    @Override
    @JsFunction(description = "Get the message service of the entry (emtpy if stack entry type is EVENT)",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Stack entry message service"))
    @HostAccess.Export
    public String messageService() {
        return messageService;
    }

    public CallStackEntryImpl withMessageService(String messageService) {
        this.messageService = messageService;
        return this;
    }

    @Override
    @JsFunction(description = "Convert stack entry to a human-readable string",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Stack entry as string"))
    @HostAccess.Export
    public String toString() {
        String str;
        if (type == CallStackEntryType.EVENT) {
            str = String.format("[ app: %s, eventTopic: %s ]", appName, eventTopic);
        } else if (type == CallStackEntryType.MESSAGE) {
            str = String.format("[ app: %s, messageType: %s, messageService: %s ]",
                    appName, messageType, messageService);
        } else {
            str = String.format("[ <Unknown Entry Type %s> ]", type);
        }

        return str;
    }

    @JsEnum(displayName = "CallStackEntryType",
            description = "Call stack entry type",
            values = {
                    @JsEnumValue(name = "EVENT", value = "EVENT"),
                    @JsEnumValue(name = "MESSAGE", value = "MESSAGE")
            })
    private static class JsCallStackEntryType {
    }
}
