package com.tracelink.dnp.sdk.models.js;

import java.util.List;

public class DnpJsYml {

    private List<JSHandler> handlers;

    public DnpJsYml() {
    }

    public List<JSHandler> getHandlers() {
        return handlers;
    }

    public void setHandlers(List<JSHandler> handlers) {
        this.handlers = handlers;
    }

    public static class JSHandler {
        private String input;
        private String output;
        private String handler;

        public JSHandler() {
        }

        public String getInput() {
            return input;
        }

        public void setInput(String input) {
            this.input = input;
        }

        public String getOutput() {
            return output;
        }

        public void setOutput(String output) {
            this.output = output;
        }

        public String getHandler() {
            return handler;
        }

        public void setHandler(String handler) {
            this.handler = handler;
        }
    }
}
