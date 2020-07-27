package com.tracelink.dnp.sdk.authzclient.opa;


public class EventInfo {
    private final String requestDataspace;
    private final String currentEventTopic;
    private final String callingMethod;

    public String getRequestDataspace() {
        return requestDataspace;
    }

    public String getCurrentEventTopic() {
        return currentEventTopic;
    }

    public String getCallingMethod() {
        return callingMethod;
    }

    private EventInfo(EventInfoBuilder builder) {
        this.requestDataspace = builder.requestDataspace;
        this.currentEventTopic = builder.currentEventTopic;
        this.callingMethod = builder.callingMethod;
    }

    public static EventInfoBuilder builder() {
        return new EventInfoBuilder();
    }


    public static class EventInfoBuilder {
        private String requestDataspace;
        private String currentEventTopic;
        private String callingMethod;

        EventInfoBuilder() {
        }

        public EventInfoBuilder withRequestDataspace(String requestDataspace) {
            this.requestDataspace = requestDataspace;
            return this;
        }

        public EventInfoBuilder withCurrentEventTopic(String currentEventTopic) {
            this.currentEventTopic = currentEventTopic;
            return this;
        }

        public EventInfoBuilder withCallingMethod(String callingMethod) {
            this.callingMethod = callingMethod;
            return this;
        }

        public EventInfo build() {
            return new EventInfo(this);
        }
    }
}