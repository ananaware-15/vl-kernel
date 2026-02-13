package com.tracelink.dnp.sdk.models.js;

import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;

/**
 * JavaScript documentation for EventClientRx.HeadersOverride class.
 */
@SuppressWarnings("unused")
@JsClass(displayName = "HeadersOverride")
public class JsHeadersOverride {
    @JsProperty(name = "processNetworkId",
            type = String.class,
            description = "The processNetworkId to override the default processNetworkId in the Headers")
    public String processNetworkId;

    @JsProperty(name = "partnerNetworkNodeId",
            type = String.class,
            description = "The partnerNetworkNodeId to override the default partnerNetworkNodeId in the Headers")
    public String partnerNetworkNodeId;

    @JsProperty(name = "serviceId",
            type = String.class,
            description = "The serviceId to override the default serviceId in the Headers")
    public String serviceId;

    @JsProperty(name = "businessObject",
            type = String.class,
            description = "The Business Object name for which the request is being processed")
    public String businessObject;

    @JsProperty(name = "baseObjectType",
            type = String.class,
            description = "The base Object Type from the UI")
    public String baseObjectType;

    @JsProperty(name = "operationType",
            type = String.class,
            description = "The type of operation done on the Business Object by the request")
    public String operationType;

    @JsProperty(name = "businessObjectTypeId",
            type = String.class,
            description = "The business object type ID")
    public String businessObjectTypeId;
}
