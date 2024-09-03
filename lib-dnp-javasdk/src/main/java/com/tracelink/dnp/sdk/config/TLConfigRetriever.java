package com.tracelink.dnp.sdk.config;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.reactivex.Single;
import io.vertx.config.ConfigChange;
import io.vertx.config.ConfigRetrieverOptions;
import io.vertx.config.ConfigStoreOptions;
import io.vertx.core.Handler;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.json.jackson.DatabindCodec;
import io.vertx.reactivex.config.ConfigRetriever;
import io.vertx.reactivex.core.Vertx;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

public class TLConfigRetriever {

    private final Vertx vertx;
    private final ContextLogger contextLogger;
    private final Handler<ConfigChange> onChangeHandler;
    private ConfigRetriever k8sRetriever;
    private String mapName = ":";

    /**
     * Construct TLConfigRetriever.
     *
     * @param vertx         - Vertx instance
     * @param contextLogger - Context logger
     * @param handler       - Handler for onConfigChange events
     */
    public TLConfigRetriever(Vertx vertx, ContextLogger contextLogger, Handler<ConfigChange> handler) {
        this.vertx = vertx;
        this.contextLogger = contextLogger;
        this.onChangeHandler = handler;
    }

    /**
     * Initialize the config retrievers.
     *
     * @return The current instance, for chaining
     */
    public Single<TLConfigRetriever> initialize()  {
        String configFilename = System.getProperty("config.file", "config.json");
        File configFile = new File(configFilename);

        ConfigRetrieverOptions options = new ConfigRetrieverOptions();

        if (configFile.exists()) {
            ConfigStoreOptions fileStore = new ConfigStoreOptions()
                    .setType("file")
                    .setOptional(true)
                    .setConfig(new JsonObject()
                            .put("path", configFilename)
                    );

            options = options.addStore(fileStore);
        }

        ConfigStoreOptions envStore = new ConfigStoreOptions()
                .setType("env")
                .setOptional(true)
                .setConfig(new JsonObject().put("keys", new JsonArray()
                        .add("NAMESPACE")
                        .add("DEPLOYMENT_NAME")
                        .add("DEPLOYMENT_TAG")));

        options = options.addStore(envStore);

        ConfigRetriever retriever = ConfigRetriever.create(vertx, options);
        return retriever.rxGetConfig()
                .map(this::updateLocatorFromEnv)
                .map(this::createConfigRetriever)
                .doOnSuccess(configRetriever -> k8sRetriever = configRetriever)
                .doOnError(e -> contextLogger.error("Failed to initialize config retriever", e))
                .map(ign -> this);
    }

    /**
     * Get the config in a reactive style.
     * @return A Single of the config
     */
    public Single<JsonObject> rxGetConfig() {
        return k8sRetriever.rxGetConfig()
                .doOnError(e -> contextLogger.error("Failed to get config for [" + mapName + "]", e));
    }

    private ConfigRetriever createConfigRetriever(LocatorInfo locatorInfo) {

        mapName = String.format("%s-conf", locatorInfo.deploymentName);
        // Setup Kubernetes Store
        contextLogger.info("Retrieving config for [" + mapName + "]");
        ConfigStoreOptions store ;

        if (locatorInfo.local) {
            if (!Files.exists(Path.of(mapName + ".json"))) {
                mapName = System.getProperty("user.dir") + "/src/main/resources/localConfig";
            }

            store = new ConfigStoreOptions()
                    .setType("file")
                    .setOptional(false)
                    .setConfig(new JsonObject()
                            .put("path", mapName + ".json")
                    );

        } else {
            store = new ConfigStoreOptions()
                    .setType("configmap")
                    .setOptional(false)
                    .setConfig(new JsonObject()
                            .put("namespace", locatorInfo.namespace)
                            .put("name", mapName)
                    );
        }

        ConfigRetrieverOptions options = new ConfigRetrieverOptions()
                .setScanPeriod(15000)
                .addStore(store);
        ConfigRetriever retriever = ConfigRetriever.create(vertx, options);
        Optional.ofNullable(this.onChangeHandler).ifPresent(retriever::listen);
        return retriever;
    }

    private LocatorInfo updateLocatorFromEnv(JsonObject jsonObject) {
        DatabindCodec.mapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        LocatorInfo info = jsonObject.mapTo(LocatorInfo.class);
        info.deploymentName = jsonObject.getString("DEPLOYMENT_NAME", info.deploymentName);
        info.deploymentTag = jsonObject.getString("DEPLOYMENT_TAG", info.deploymentTag);
        info.namespace = jsonObject.getString("NAMESPACE", info.namespace);
        contextLogger.info("LocatorInfo: {}", Json.encode(info));
        return info;
    }
}
