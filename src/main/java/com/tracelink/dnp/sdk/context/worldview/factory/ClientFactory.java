package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.wv.utils.schema.SchemaValidator;

/**
 * Abstract class that specifies common method to create different
 * types of worldview client
 */
public abstract class ClientFactory {

    protected static final String ES_SERVICE_NAME = "es";
    Class<?> clientClass;

    /**
     * Create worldview client
     *
     * @param eventHeaders eventHeaders
     * @param clientConfiguration AWS client configuration
     * @param schemaValidator the schema validator
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @return {@link AwsClient}
     */
    public abstract AwsClient createClient(EventHeaders eventHeaders,
                                           AwsClientConfiguration clientConfiguration,
                                           SchemaValidator schemaValidator,
                                           ContextLogger contextLogger);

    /**
     * Get the client class for type checking
     * @return {@link java.lang.Class}
     */
    public abstract Class<?> getClientClass();
}
