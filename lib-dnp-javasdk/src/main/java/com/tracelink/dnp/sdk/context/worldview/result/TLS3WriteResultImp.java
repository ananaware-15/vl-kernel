package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.graalvm.polyglot.HostAccess;

import java.util.List;

@JsClass(displayName = "TLS3WriteResult")
public class TLS3WriteResultImp implements WriteResult {
    private final List<WriteResultEntry> documents;

    public TLS3WriteResultImp(List<WriteResultEntry> documents) {
        this.documents = documents;
    }

    @JsProperty(type = TLS3WriteResultEntryImpl.class,
            isArray = true,
            name = "documents",
            description = "Documents")
    @JsonGetter("documents")
    @HostAccess.Export
    @Override
    public List<WriteResultEntry> documents() {
        return documents;
    }
}
