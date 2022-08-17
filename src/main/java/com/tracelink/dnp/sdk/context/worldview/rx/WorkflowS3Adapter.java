package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.utils.parser.JsonObject;

public abstract class WorkflowS3Adapter implements WorkflowWorldviewAdapter {
    protected JsonObject jsonObject;

    public void setData(JsonObject jsonObject) {
        this.jsonObject = jsonObject;
    }
}
