package com.tracelink.tde.sdk.config;

import com.fasterxml.jackson.databind.DeserializationFeature;
import io.reactivex.Single;
import io.vertx.config.ConfigChange;
import io.vertx.config.ConfigRetrieverOptions;
import io.vertx.config.ConfigStoreOptions;
import io.vertx.core.Handler;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.config.ConfigRetriever;
import io.vertx.reactivex.core.Vertx;

import java.io.File;
import java.util.Optional;

public class TLConfigRetriever {

    private Logger logger = LoggerFactory.getLogger(TLConfigRetriever.class);

    private Vertx vertx;
    private Single<ConfigRetriever> k8sRetrieverRx;
    private ConfigRetriever k8sRetriever;
    private String mapName = "--";
    private Handler<ConfigChange> onChangeHandler = null;

    public TLConfigRetriever(Vertx vertx) {
        this.vertx = vertx;
    }

    /**
     * Initialize the config retrievers
     * @param handler - Handler to register as a listener
     */
    public void initialize(Handler<ConfigChange> handler)  {
        this.onChangeHandler = handler;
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
                        .add("PROVIDER")
                        .add("BUILD_NUMBER")
                        .add("PACKAGE_NAME")
                        .add("PACKAGE_VERSION")
                        .add("NAMESPACE")));

        options = options.addStore(envStore);

        ConfigRetriever retriever = ConfigRetriever.create(vertx, options);

        k8sRetrieverRx = retriever.rxGetConfig()
                .map(this::updateLocatorFromEnv)
                .map(this::createConfigRetriever)
                .doOnError(e -> logger.error("Failed to get config", e));
    }

    /**
     * Get the config in a reactive style.
     * @return A Single of the config
     */
    public Single<JsonObject> rxGetConfig() {
        return k8sRetrieverRx
                .flatMap(ConfigRetriever::rxGetConfig)
                .doOnError(e -> logger.error("Failed to get config for [" + mapName + "]", e));
    }

    private ConfigRetriever createConfigRetriever(LocatorInfo locatorInfo) {

        mapName = String.format("%s-%s-%s-configmap", locatorInfo.provider,
                locatorInfo.packageName, locatorInfo.packageVersion);
        // Setup Kubernetes Store
        logger.info("Retrieving config for [" + mapName + "]");
        ConfigStoreOptions store ;

        if (locatorInfo.local) {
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
                .setScanPeriod(2000)
                .addStore(store);
        k8sRetriever = ConfigRetriever.create(vertx, options);
        Optional.ofNullable(this.onChangeHandler)
                .ifPresent(h -> k8sRetriever.getDelegate().listen(h));
        return k8sRetriever;
    }

    private LocatorInfo updateLocatorFromEnv(JsonObject jsonObject) {
        Json.mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        LocatorInfo info = jsonObject.mapTo(LocatorInfo.class);
        info.provider = jsonObject.getString("PROVIDER", info.provider);
        info.buildNumber = jsonObject.getString("BUILD_NUMBER", info.buildNumber);
        info.packageName = jsonObject.getString("PACKAGE_NAME", info.packageName);
        info.packageVersion = jsonObject.getString("PACKAGE_VERSION", info.packageVersion);
        info.namespace = jsonObject.getString("NAMESPACE", info.namespace);
        logger.info(Json.encodePrettily(info));
        return info;
    }
}
