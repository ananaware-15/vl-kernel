package com.tracelink.dnp.sdk.context.worldview.result;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.tracelink.dnp.api.context.worldview.custompersister.result.DeleteResult;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.List;

/**
 * Default implementation of the extensible delete result contract.
 */
@JsClass(displayName = "ExtensibleDeleteResult")
public class ExtensibleDeleteResultImpl implements DeleteResult {
    private List<String> keys;

    /**
     * Creates an empty extensible delete result.
     */
    public ExtensibleDeleteResultImpl() {
        keys = new ArrayList<>();
    }

    /**
     * A list of keys that were deleted.
     *
     * @return the deleted keys
     */
    @JsProperty(type = String.class,
            isArray = true,
            name = "keys",
            description = "Deleted Keys")
    @JsonGetter("keys")
    @HostAccess.Export
    @Override
    public List<String> keys() {
        return keys;
    }
}
