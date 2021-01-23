package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactoryTest;
import com.tracelink.dnp.sdk.context.worldview.js.elasticsearch.ElasticsearchClientJsTest;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImplTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

@RunWith(Suite.class)
@Suite.SuiteClasses({BaseElasticsearchClientTest.class, ElasticsearchClientRxImplTest.class,
        ElasticsearchClientImplTest.class, ClientFactoryTest.class, ElasticsearchClientJsTest.class})
public class ElasticsearchClientTestSuite {
}
