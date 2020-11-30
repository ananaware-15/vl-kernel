package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.models.ProxyEvent;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_JS_APP_MODULE;

public class ModuleInformation {
    private String moduleFileName;
    private DataObject dataObjects = new DataObject();
    private List<String> nonPersistentObject = Lists.newArrayList();
    private List<String> customActions = Lists.newArrayList();
    private List<String> uses = Lists.newArrayList();
    private List<String> enforcementPoints = Lists.newArrayList();
    private List<String> permissions = Lists.newArrayList();
    private boolean linking = false;
    private List<String> linkingOff = Lists.newArrayList();
    private List<ProxyEvent> proxyEvents = Lists.newArrayList();

    public ModuleInformation() {
    }

    public String getModuleFileName() {
        return StringUtils.defaultIfEmpty(moduleFileName, DEFAULT_JS_APP_MODULE);
    }

    public void setModuleFileName(String moduleFileName) {
        this.moduleFileName = moduleFileName;
    }

    public DataObject getDataObjects() {
        return dataObjects;
    }

    public void setDataObjects(DataObject dataObjects) {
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

    public List<String> getEnforcementPoints() {
        return enforcementPoints;
    }

    public void setEnforcementPoints(List<String> enforcementPoints) {
        this.enforcementPoints = enforcementPoints;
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

    public List<ProxyEvent> getProxyEvents() {
        return proxyEvents;
    }

    public void setProxyEvents(List<ProxyEvent> proxyEvents) {
        this.proxyEvents = proxyEvents;
    }

    public List<String> getPermissions() {
        return permissions;
    }

    public void setPermissions(List<String> permissions) {
        this.permissions = permissions;
    }
}
