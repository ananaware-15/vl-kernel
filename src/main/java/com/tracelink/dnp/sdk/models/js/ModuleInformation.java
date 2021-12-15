package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.tracelink.dnp.sdk.appregister.ModuleStyle;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Set;

public class ModuleInformation {
    private ModuleStyle moduleStyle;
    private String moduleFileName = StringUtils.EMPTY;
    private DataObject dataObjects = new DataObject();
    private List<String> customActions = Lists.newArrayList();
    private ModuleUses uses = new ModuleUses();
    private List<String> enforcementPoints = Lists.newArrayList();
    private List<String> permissions = Lists.newArrayList();
    private List<String> esSchemas = Lists.newArrayList();
    private List<String> esMappings = Lists.newArrayList();
    private boolean linking = false;
    private List<String> linkingOff = Lists.newArrayList();

    public ModuleInformation() {
    }

    public ModuleStyle getModuleStyle() {
        return moduleStyle;
    }

    public void setModuleStyle(ModuleStyle moduleStyle) {
        this.moduleStyle = moduleStyle;
    }

    public String getModuleFileName() {
        return moduleFileName;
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

    public List<String> getCustomActions() {
        return customActions;
    }

    public void setCustomActions(List<String> customActions) {
        this.customActions = customActions;
    }

    public ModuleUses getUses() {
        return uses;
    }

    public void setUses(ModuleUses uses) {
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

    public List<String> getPermissions() {
        return permissions;
    }

    public void setPermissions(List<String> permissions) {
        this.permissions = permissions;
    }

    public List<String> getEsSchemas() {
        return esSchemas;
    }

    public void setEsSchemas(List<String> esSchemas) {
        this.esSchemas = esSchemas;
    }

    public List<String> getEsMappings() {
        return esMappings;
    }

    public void setEsMappings(List<String> esMappings) {
        this.esMappings = esMappings;
    }
}
