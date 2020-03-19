package com.tracelink.dnp.sdk.events.client.models;

public class HeaderInfo {

    private String topic;
    private String header;
    private String appName;
    private String owner;
    private String prefix;
    private long headerVersion;

    /**
     *
     * @param topic         - Topic in header
     * @param header        - Stringified header
     * @param headerVersion - Version of header
     * @param appName       - Application name
     * @param owner         - Application owner
     * @param prefix        - The prefix for event bus address
     */
    public HeaderInfo(String topic, String header, long headerVersion, String appName, String owner, String prefix) {
        this.topic = topic;
        this.header = header;
        this.headerVersion = headerVersion;
        this.appName = appName;
        this.owner = owner;
        this.prefix = prefix;
    }

    private HeaderInfo() {
    }

    private HeaderInfo(Builder builder) {
        topic = builder.topic;
        header = builder.header;
        appName = builder.appName;
        owner = builder.owner;
        prefix = builder.prefix;
        headerVersion = builder.headerVersion;
    }

    public String topic() {
        return topic;
    }

    public String header() {
        return header;
    }

    public long headerVersion() {
        return headerVersion;
    }

    public String appName() {
        return appName;
    }

    public String owner() {
        return owner;
    }

    public String prefix() {
        return prefix;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String topic;
        private String header;
        private String appName;
        private String owner;
        private String prefix;
        private int headerVersion;

        private Builder() {
        }

        public Builder withTopic(String val) {
            topic = val;
            return this;
        }

        public Builder withHeader(String val) {
            header = val;
            return this;
        }

        public Builder withAppName(String val) {
            appName = val;
            return this;
        }

        public Builder withOwner(String val) {
            owner = val;
            return this;
        }

        public Builder withPrefix(String val) {
            prefix = val;
            return this;
        }

        public Builder withHeaderVersion(int val) {
            headerVersion = val;
            return this;
        }

        public HeaderInfo build() {
            return new HeaderInfo(this);
        }
    }
}
