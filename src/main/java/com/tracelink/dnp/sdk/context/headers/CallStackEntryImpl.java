package com.tracelink.dnp.sdk.context.headers;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

public class CallStackEntryImpl implements CallStackEntry {

    private CallStackEntryType type;
    private String appName;
    private String eventTopic = StringUtils.EMPTY;
    private String messageType = StringUtils.EMPTY;
    private String messageService = StringUtils.EMPTY;

    @Override
    @HostAccess.Export
    public CallStackEntryType type() {
        return type;
    }

    public CallStackEntryImpl withType(CallStackEntryType type) {
        this.type = type;
        return this;
    }

    @Override
    @HostAccess.Export
    public String appName() {
        return appName;
    }

    public CallStackEntryImpl withAppName(String appName) {
        this.appName = appName;
        return this;
    }

    @Override
    @HostAccess.Export
    public String eventTopic() {
        return eventTopic;
    }

    public CallStackEntryImpl withEventTopic(String eventTopic) {
        this.eventTopic = eventTopic;
        return this;
    }

    @Override
    @HostAccess.Export
    public String messageType() {
        return messageType;
    }

    public CallStackEntryImpl withMessageType(String messageType) {
        this.messageType = messageType;
        return this;
    }

    @Override
    @HostAccess.Export
    public String messageService() {
        return messageService;
    }

    public CallStackEntryImpl withMessageService(String messageService) {
        this.messageService = messageService;
        return this;
    }

    @Override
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
}
