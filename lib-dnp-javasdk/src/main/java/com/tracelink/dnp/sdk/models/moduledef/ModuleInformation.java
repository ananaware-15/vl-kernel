package com.tracelink.dnp.sdk.models.moduledef;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.appregister.ModuleStyle;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

public class ModuleInformation {
    private ModuleStyle moduleStyle;
    private String moduleFileName = StringUtils.EMPTY;
    private DataObject dataObjects = new DataObject();
    private List<CustomPersisterDefinition> customPersisters = Lists.newArrayList();
    private List<String> customActions = Lists.newArrayList();
    private ModuleUses uses = new ModuleUses();
    private List<String> enforcementPoints = Lists.newArrayList();
    private List<String> permissions = Lists.newArrayList();
    private List<String> esSchemas = Lists.newArrayList();
    private List<String> esMappings = Lists.newArrayList();
    private List<String> vdbSchemas = Lists.newArrayList();
    private List<String> vdbMappings = Lists.newArrayList();
    private List<String> lakehouseSchemas = Lists.newArrayList();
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

    public List<CustomPersisterDefinition> getCustomPersisters() {
        return customPersisters;
    }

    public void setCustomPersisters(List<CustomPersisterDefinition> customPersisters) {
        this.customPersisters = customPersisters;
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

    public List<String> getVbdSchemas() {
        return vdbSchemas;
    }

    public void setVdbSchemas(List<String> vdbSchemas) {
        this.vdbSchemas = vdbSchemas;
    }

    public List<String> getVdbMappings() {
        return vdbMappings;
    }

    public void setVdbMappings(List<String> vdbMappings) {
        this.vdbMappings = vdbMappings;
    }

    public List<String> getLakehouseSchemas() {
        return lakehouseSchemas;
    }

    public void setLakehouseSchemas(List<String> lakehouseSchemas) {
        this.lakehouseSchemas = lakehouseSchemas;
    }
}
