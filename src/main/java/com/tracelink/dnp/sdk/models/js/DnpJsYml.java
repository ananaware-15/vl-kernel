package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_JS_APP_MODULE;

public class DnpJsYml {

    private List<JsHandlerInfo> handlers = Lists.newArrayList();
    private JsTLApplicationModuleAnnotation moduleAnnotationData = new JsTLApplicationModuleAnnotation();

    public DnpJsYml() {
    }

    public List<JsHandlerInfo> getHandlers() {
        return handlers;
    }

    public void setHandlers(List<JsHandlerInfo> handlers) {
        this.handlers = handlers;
    }

    public JsTLApplicationModuleAnnotation getModuleAnnotationData() {
        return moduleAnnotationData;
    }

    public void setModuleAnnotationData(JsTLApplicationModuleAnnotation moduleAnnotationData) {
        this.moduleAnnotationData = moduleAnnotationData;
    }

    public DnpJsYml withModuleAnnotationData(JsTLApplicationModuleAnnotation moduleAnnotationData) {
        this.moduleAnnotationData = moduleAnnotationData;
        return this;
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

    public static class JsTLApplicationModuleAnnotation {
        private String entry;
        private List<String> dataObjects = Lists.newArrayList();
        private List<String> nonPersistentObject = Lists.newArrayList();
        private List<String> customActions = Lists.newArrayList();
        private List<String> uses = Lists.newArrayList();
        private List<String> policies = Lists.newArrayList();
        private boolean linking = false;
        private List<String> linkingOff = Lists.newArrayList();

        public JsTLApplicationModuleAnnotation() {
        }

        public String getEntry() {
            return StringUtils.defaultIfEmpty(entry, DEFAULT_JS_APP_MODULE);
        }

        public void setEntry(String entry) {
            this.entry = entry;
        }

        public List<String> getDataObjects() {
            return dataObjects;
        }

        public void setDataObjects(List<String> dataObjects) {
            this.dataObjects = dataObjects;
        }

        public List<String> getNonPersistentObject() {
            return nonPersistentObject;
        }

        public void setNonPersistentObject(List<String> nonPersistentObject) {
            this.nonPersistentObject = nonPersistentObject;
        }

        public List<String> getCustomActions() {
            return customActions;
        }

        public void setCustomActions(List<String> customActions) {
            this.customActions = customActions;
        }

        public List<String> getUses() {
            return uses;
        }

        public void setUses(List<String> uses) {
            this.uses = uses;
        }

        public List<String> getPolicies() {
            return policies;
        }

        public void setPolicies(List<String> policies) {
            this.policies = policies;
        }

        public boolean isLinking() {
            return linking;
        }

        public void setLinking(boolean linking) {
            this.linking = linking;
        }

        public List<String> getLinkingOff() {
            return linkingOff;
        }

        public void setLinkingOff(List<String> linkingOff) {
            this.linkingOff = linkingOff;
        }
    }
}
