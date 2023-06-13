package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.elasticsearch.ElasticsearchRestHighLevelClientFactory;
import com.tracelink.dnp.adminutils.elasticsearch.ElasticsearchRestHighLevelClientFactoryProvider;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;

public class ElasticsearchRestHighLevelClientFactoryProviderImpl
        implements ElasticsearchRestHighLevelClientFactoryProvider {

    @Override
    public ElasticsearchRestHighLevelClientFactory getClientFactory(ContextLogger contextLogger) {
        return new InternalElasticsearchClientFactory(contextLogger, VertxUtils.getInstance().getVertx().orElseThrow(),
                ApplicationContext.get().orElseThrow(e -> new RuntimeException("ModuleContext is not set when trying "
                        + "to get ElasticsearchClientFactoryProvider", e)));
    }
}
