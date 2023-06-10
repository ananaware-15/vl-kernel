package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.elasticsearch.ElasticsearchRestHighLevelClientFactory;
import com.tracelink.dnp.adminutils.elasticsearch.ElasticsearchRestHighLevelClientFactoryProvider;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;

public class ElasticsearchClientFactoryProvider implements ElasticsearchRestHighLevelClientFactoryProvider {

    private final ModuleContext moduleContext;

    /**
     * Default contructor. Inside the constructor moduleContext is set since it'd be needed for
     * getting the factory class for Elasticsearch RestHighLevelClient
     */
    public ElasticsearchClientFactoryProvider() {
        // The earliest this is called by client is inside the DnpApplicationModuleRx start method. At that point,
        // moduleContext will have been set. Also the only information we need is the AWS related configuration
        // which is the same across modules
        moduleContext = ApplicationContext.get()
                .orElseThrow(e -> new RuntimeException("ModuleContext is not set when trying "
                        + "to get ElasticsearchClientFactoryProvider", e));
    }

    @Override
    public ElasticsearchRestHighLevelClientFactory getClientFactory(ContextLogger contextLogger) {
        return new InternalElasticsearchClientFactory(contextLogger, VertxUtils.getInstance().getVertx().orElseThrow(),
                moduleContext);
    }
}
