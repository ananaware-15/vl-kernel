package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;

import java.util.List;

public abstract class WorkflowTLDBAdapter implements WorkflowWorldviewAdapter {
    protected List<WriteResultEntry> results;

    public void setData(List<WriteResultEntry> results) {
        this.results = results;
    }

    public List<WriteResultEntry> getData() {
        return results;
    }
}
