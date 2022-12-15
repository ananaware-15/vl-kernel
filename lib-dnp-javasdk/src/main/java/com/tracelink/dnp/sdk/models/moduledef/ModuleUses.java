package com.tracelink.dnp.sdk.models.moduledef;

import com.google.common.collect.Lists;

import java.util.List;

public class ModuleUses {
    private List<String> types = Lists.newArrayList();
    private List<String> relationships = Lists.newArrayList();
    private List<String> actions = Lists.newArrayList();

    public List<String> getTypes() {
        return types;
    }

    public void setTypes(List<String> types) {
        this.types = types;
    }

    public List<String> getRelationships() {
        return relationships;
    }

    public void setRelationships(List<String> relationships) {
        this.relationships = relationships;
    }

    public List<String> getActions() {
        return actions;
    }

    public void setActions(List<String> actions) {
        this.actions = actions;
    }
}
