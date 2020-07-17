package com.tracelink.dnp.sdk.models.js;

import java.util.List;

public class DnpJsYml {

    private List<JsHandlerInfo> handlers;

    public DnpJsYml() {
    }

    public List<JsHandlerInfo> getHandlers() {
        return handlers;
    }

    public void setHandlers(List<JsHandlerInfo> handlers) {
        this.handlers = handlers;
    }

    public static class JsHandlerInfo {
        private String input;
        private String output;
        private String handler;

        public JsHandlerInfo() {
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
