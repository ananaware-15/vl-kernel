package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.wv.utils.schema.SchemaValidator;

public abstract class BaseWorldviewClient {

    public static final String OWNER_ID = "ownerId";
    public static final String PARTNER_NODE_ID = "partnerNodeId";
    public static final String PROCESS_NETWORK_ID = "processNetworkId";
    public static final String OBJECT_TYPE = "objectType";
    public static final String SCHEMA_ID = "schemaId";
    public static final String SCHEMA_VERSION = "objectTypeSchemaVersion";
    public static final String APP_NAME = "appName";
    public static final String DATASPACE = "dataspace";
    public static final String DATA_NODE = "data";

    protected final DnpHeaderData dnpHeaderData;
    protected final String dataspace;
    protected final String application;
    protected final String ownerId;
    protected final String processNetworkId;
    protected final ContextLogger contextLogger;
    protected final SchemaValidator schemaValidator;
    protected final WvAccessControls wvAccessControls;

    protected BaseWorldviewClient(
            ContextLogger contextLogger,
            DnpHeaderData dnpHeaderData,
            SchemaValidator schemaValidator,
            WvAccessControls wvAccessControls) {
        this.dnpHeaderData = dnpHeaderData;
        this.ownerId = dnpHeaderData.getOwnerId();
        this.dataspace = dnpHeaderData.getDataSpace();
        this.processNetworkId = dnpHeaderData.getProcessNetworkId();
        this.application = dnpHeaderData.getAppName();
        this.contextLogger = contextLogger;
        this.schemaValidator = schemaValidator;
        this.wvAccessControls = wvAccessControls;
    }

}
