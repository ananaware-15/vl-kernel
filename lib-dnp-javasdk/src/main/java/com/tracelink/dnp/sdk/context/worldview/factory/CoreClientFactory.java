package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public interface CoreClientFactory {

    String DEFAULT_ES_ENDPOINT = "https://general-worldview-es";
    <T> T createCoreClient(Class<T> clientClass, Vertx vertx, AwsClientConfiguration awsClientConfiguration);

    /**
     * Load clients into local cache/map
     * @param coreClientFactory any instance of CoreClientFactory interface
     * @param awsHub awsHub class
     * @param contextLogger logger
     * @param dataspace     dataspace
     * @param awsClientConfiguration AWS Client configuration object
     * @param clientClasses list of clients to be created/loaded through AwsHub
     * @return Map of requested clients
     */
    default Map<? extends Class<?>, ?> loadClients(CoreClientFactory coreClientFactory,
                                                   AwsHub awsHub,
                                                   ContextLogger contextLogger,
                                                   String dataspace,
                                                   AwsClientConfiguration awsClientConfiguration,
                                                   List<Class<?>> clientClasses) {
        return loadClients(coreClientFactory, awsHub, contextLogger, dataspace,
                awsClientConfiguration, clientClasses, false);
    }

    /**
     * Load clients into local cache/map
     * @param coreClientFactory any instance of CoreClientFactory interface
     * @param awsHub awsHub class
     * @param contextLogger logger
     * @param dataspace     dataspace
     * @param awsClientConfiguration AWS Client configuration object
     * @param clientClasses list of clients to be created/loaded through AwsHub
     * @param createNewClient If true, a new client will be created; otherwise, cached client will be returned.
     * @return Map of requested clients
     */
    default Map<? extends Class<?>, ?> loadClients(CoreClientFactory coreClientFactory,
                                                   AwsHub awsHub,
                                                   ContextLogger contextLogger,
                                                   String dataspace,
                                                   AwsClientConfiguration awsClientConfiguration,
                                                   List<Class<?>> clientClasses,
                                                   boolean createNewClient) {
        // Need to revert back to debug level once QA is done.
        contextLogger.info("getRxClient loadClients:{} , createNewClient :{}", clientClasses, createNewClient);
        return clientClasses.stream()
                .collect(Collectors.toMap(
                        clientClass -> clientClass,
                        clientClass -> createNewClient
                                ? awsHub.createClient(dataspace, coreClientFactory, clientClass,
                                        contextLogger, awsClientConfiguration) :
                                awsHub.getClient(dataspace, coreClientFactory, clientClass,
                                        contextLogger, awsClientConfiguration)));
    }


    default RuntimeException createUnknownClassRuntimeException(Class<?> clientClass) {
        return new RuntimeException(String.format("Unknown class for worldview generic client: %s", clientClass));
    }

}
