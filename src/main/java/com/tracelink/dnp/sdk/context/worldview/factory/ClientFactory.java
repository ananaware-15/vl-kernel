package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Abstract class that specifies common method to create different
 * types of worldview client
 */
public abstract class ClientFactory {

    protected static final String ES_SERVICE_NAME = "es";
    protected static final String DEFAULT_ES_ENDPOINT = "https://general-worldview-es";

    protected final AwsClientConfiguration clientConfig;
    protected final ContextLogger contextLogger;
    protected final EventHeaders eventHeaders;
    protected final Map<Class<?>, Object> coreClients = new HashMap<>();
    protected final ModuleContext moduleContext;
    protected final Vertx vertx;
    protected final AwsHub awsHub;

    protected List<Class<?>> clientClasses;

    protected ClientFactory(ContextLogger contextLogger,
                            EventHeaders eventHeaders,
                            ModuleContext moduleContext,
                            Vertx vertx) {
        this.contextLogger = contextLogger;
        this.eventHeaders = eventHeaders;
        this.moduleContext = moduleContext;
        this.vertx = vertx;
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.awsHub = AwsHub.getInstance(vertx, moduleContext, contextLogger);
    }

    /**
     * Create worldview client
     *
     * @return {@link AwsClient}
     */
    public abstract AwsClient createClient();

    public abstract <T> T createCoreClient(Class<T> clientClass);

    /**
     * Load clients into local cache/map
     *
     * @param vertx Vertx
     * @param contextLogger logger
     * @param moduleContext moduleContext
     * @param dataspace dataspace
     */
    protected void loadClients(Vertx vertx,
                               ContextLogger contextLogger,
                               ModuleContext moduleContext,
                               String dataspace) {

        clientClasses.forEach(clientClass -> {
            coreClients.put(
                    clientClass,
                    awsHub.getClient(dataspace, this, clientClass, contextLogger));
        });
    }

    protected RuntimeException createUnknownClassRuntimeException(Class<?> clientClass) {
        return new RuntimeException(String.format("Unknown class for worldview generic client: %s", clientClass));
    }

    protected AWSRequestSigningInterceptor getAwsSigningInterceptor() {
        Aws4PresignerParams params = Aws4PresignerParams.builder()
                .awsCredentials(clientConfig.getCredentialsProvider().resolveCredentials())
                .signingName(ES_SERVICE_NAME)
                .signingRegion(clientConfig.getRegion())
                .build();

        Aws4Signer signer = Aws4Signer.create();

        return new AWSRequestSigningInterceptor(signer, params);
    }

    protected String getElasticsearchEndpoint() {
        String esEndpoint = DEFAULT_ES_ENDPOINT;
        if (clientConfig.getElasticsearchConfiguration() != null
                && StringUtils.isNotEmpty(clientConfig.getElasticsearchConfiguration().getVpcEndpoint())) {
            esEndpoint = clientConfig.getElasticsearchConfiguration().getVpcEndpoint();
        }
        contextLogger.info("es endpoint configured to {}", esEndpoint);
        return esEndpoint;
    }
}
