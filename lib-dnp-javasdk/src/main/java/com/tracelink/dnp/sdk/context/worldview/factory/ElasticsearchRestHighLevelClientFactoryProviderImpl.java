package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.elasticsearch.ElasticsearchRestHighLevelClientFactory;
import com.tracelink.dnp.adminutils.elasticsearch.ElasticsearchRestHighLevelClientFactoryProvider;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.utils.functional.Try;
import com.google.auto.service.AutoService;

@AutoService(ElasticsearchRestHighLevelClientFactoryProvider.class)
public class ElasticsearchRestHighLevelClientFactoryProviderImpl
        implements ElasticsearchRestHighLevelClientFactoryProvider {

    @Override
    public ElasticsearchRestHighLevelClientFactory getClientFactory(DnpContextRx context) {
        return Try.ofNullable(context)
                .map(DnpContextRxImpl.class::cast)
                .map(DnpContextRxImpl::getModuleContext)
                .map(moduleContext -> new InternalElasticsearchClientFactory(context.log(),
                        VertxUtils.getInstance().getVertx().orElseThrow(),
                        moduleContext))
                .orElseThrow(ex ->
                        new IllegalStateException("Failed to get Elasticsearch RestHighLevelClient Factory", ex));
    }
}
