package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.utils.parser.JsonObject;

public abstract class WorkflowS3Adapter implements WorkflowWorldviewAdapter {
    protected JsonObject jsonObject;
    protected S3TypeEnum s3TypeEnum;

    protected WorkflowS3Adapter(S3TypeEnum s3TypeEnum) {
        this.s3TypeEnum = s3TypeEnum;
    }

    public void setData(JsonObject jsonObject) {
        this.jsonObject = jsonObject;
    }
}
