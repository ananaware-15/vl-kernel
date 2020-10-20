package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_JS_APP_MODULE;

public class JsTLApplicationModuleInfo {
    private String entry;
    private List<String> dataObjects = Lists.newArrayList();
    private List<String> nonPersistentObject = Lists.newArrayList();
    private List<String> customActions = Lists.newArrayList();
    private List<String> uses = Lists.newArrayList();
    private List<String> policies = Lists.newArrayList();
    private boolean linking = false;
    private List<String> linkingOff = Lists.newArrayList();

    public JsTLApplicationModuleInfo() {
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
