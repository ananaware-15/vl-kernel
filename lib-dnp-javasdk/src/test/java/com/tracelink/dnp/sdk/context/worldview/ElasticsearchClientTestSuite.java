package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactoryTest;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtilsTest;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtilsTest;
import com.tracelink.dnp.sdk.context.worldview.js.elasticsearch.ElasticsearchClientJsTest;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImplTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

/**
 * Test suite to run all Elasticsearch related tests. Before running it, please comment out
 * the @Ignore annotation when present in any of the classes in the SuiteClasses list below
 */
@RunWith(Suite.class)
@Suite.SuiteClasses({BaseElasticsearchClientTest.class, ElasticsearchClientRxImplTest.class,
        ElasticsearchClientImplTest.class, ElasticsearchUtilsTest.class, ElasticsearchClientJsTest.class,
        ClientFactoryTest.class, ElasticsearchIndexUtilsTest.class})
public class ElasticsearchClientTestSuite {
}
