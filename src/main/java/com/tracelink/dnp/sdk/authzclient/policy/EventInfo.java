package com.tracelink.dnp.sdk.authzclient.policy;


public class EventInfo {
    private String requestDataspace;

    public String getRequestDataspace() {
        return requestDataspace;
    }

    public String getCurrentEventTopic() {
        return currentEventTopic;
    }

    public String getCallingMethod() {
        return callingMethod;
    }

    private String currentEventTopic;
    private String callingMethod;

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

        EventInfoBuilder withRequestDataspace(String requestDataspace) {
            this.requestDataspace = requestDataspace;
            return this;
        }

        EventInfoBuilder withCurrentEventTopic(String currentEventTopic) {
            this.currentEventTopic = currentEventTopic;
            return this;
        }

        EventInfoBuilder withCallingMethod(String callingMethod) {
            this.callingMethod = callingMethod;
            return this;
        }

        public EventInfo build() {
            return new EventInfo(this);
        }
    }
}