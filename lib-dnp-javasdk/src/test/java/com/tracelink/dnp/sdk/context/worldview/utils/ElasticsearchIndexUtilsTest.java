package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import org.apache.commons.lang3.tuple.Pair;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.client.IndicesClient;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.CreateIndexResponse;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.core.rest.RestStatus;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.io.IOException;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit test class for the {@link ElasticsearchIndexUtils} class
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({IndicesClient.class, RestHighLevelClient.class, ElasticsearchIndexUtils.class})
public class ElasticsearchIndexUtilsTest {

    private final RestHighLevelClient restHighLevelClient = PowerMockito.mock(RestHighLevelClient.class);
    private final IndicesClient indicesClient = PowerMockito.mock(IndicesClient.class);
    private final CreateIndexResponse createIndexResponse = mock(CreateIndexResponse.class);

    private final Pair<Boolean, Boolean> shouldPushISMPolicyAndUltrawarmEnabled = Pair.of(true, false);

    /**
     * To prepare mocks / stubs for each UT
     */
    @Before
    public void beforeEach() throws IOException {
        when(restHighLevelClient.indices()).thenReturn(indicesClient);
    }

    /**
     * Unit test for createIndexAndAliases method
     * when :
     * isInitialIndex = false
     * indexExists = false
     * No Error
     *
     * @throws IOException : IO Exception
     */
    @Test
    public void createIndexAndAliasesTest_WithDefaults() throws IOException {
        PowerMockito.mockStatic(ElasticsearchIndexUtils.class);
        when(restHighLevelClient.indices().create(any(CreateIndexRequest.class), any(RequestOptions.class)))
                .thenReturn(createIndexResponse);

        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
        PowerMockito.verifyStatic(ElasticsearchIndexUtils.class);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
    }

    /**
     * Unit test for createIndexAndAliases method
     * when : InitializationError
     * <p>
     * isInitialIndex : false
     * indexExists : false
     * With Error - IOException
     *
     * @throws IOException : IO Exception
     */
    @Test(expected = ElasticsearchInitializationException.class)
    public void createIndexAndAliasesTest_WithInitializationError() throws Exception {
        PowerMockito.spy(ElasticsearchIndexUtils.class);
        var writeAlias = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE) + "_write";
        PowerMockito.doReturn(Optional.of("someOpenIndexName")).when(ElasticsearchIndexUtils.class, "getCurrentWriteIndexName", writeAlias, null);
        when(restHighLevelClient.indices().create(any(CreateIndexRequest.class), any(RequestOptions.class)))
                .thenThrow(new IOException());
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
    }

    /**
     * Unit test for createIndexAndAliases method
     * when : StatusError
     * <p>
     * isInitialIndex : false
     * indexExists : false
     * With Error - resource found
     *
     * @throws IOException : IO Exception
     */
    @Test
    public void createIndexAndAliasesTest_WithStatusError() throws IOException {
        PowerMockito.mockStatic(ElasticsearchIndexUtils.class);
        when(restHighLevelClient.indices().create(any(CreateIndexRequest.class), any(RequestOptions.class)))
                .thenThrow(new OpenSearchStatusException("resource_already_exists_exception", RestStatus.FOUND));

        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
        PowerMockito.verifyStatic(ElasticsearchIndexUtils.class);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
    }

    /**
     * Unit test for createIndexAndAliases method
     * when : ConflictError
     * <p>
     * isInitialIndex : false
     * indexExists : false
     * With Error - resource conflict
     *
     * @throws IOException : IO Exception
     */
    @Test(expected = ElasticsearchInitializationException.class)
    public void createIndexAndAliasesTest_WithConflictError() throws Exception {
        PowerMockito.spy(ElasticsearchIndexUtils.class);
        var writeAlias = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.MUTABLE) + "_write";
        PowerMockito.doReturn(Optional.of("someOpenIndexName")).when(ElasticsearchIndexUtils.class, "getCurrentWriteIndexName", writeAlias, null);
        when(restHighLevelClient.indices().create(any(CreateIndexRequest.class), any(RequestOptions.class)))
                .thenThrow(new OpenSearchStatusException("resource_conflict", RestStatus.CONFLICT));
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
    }

    /**
     * Unit test for createIndexAndAliases method
     * when : indexExists
     * <p>
     * isInitialIndex : false
     * indexExists : true
     * No Error
     *
     * @throws IOException : IO Exception
     */
    @Test
    public void createIndexAndAliasesTest_WithIndexExists() throws IOException {
        PowerMockito.mockStatic(ElasticsearchIndexUtils.class);
        when(restHighLevelClient.indices().exists(any(GetIndexRequest.class), any(RequestOptions.class)))
                .thenReturn(true);

        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
        PowerMockito.verifyStatic(ElasticsearchIndexUtils.class);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
    }

    /**
     * Unit test for createIndexAndAliases method
     * when
     * <p>
     * isInitialIndex : true
     * indexExists : false
     * No Error
     *
     * @throws IOException : IO Exception
     */
    @Test
    public void createIndexAndAliasesTest_WithInitialIndex() throws IOException {
        PowerMockito.mockStatic(ElasticsearchIndexUtils.class);
        when(restHighLevelClient.indices().create(any(CreateIndexRequest.class), any(RequestOptions.class)))
                .thenReturn(createIndexResponse);

        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
        PowerMockito.verifyStatic(ElasticsearchIndexUtils.class);
        ElasticsearchIndexUtils.createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE, null, shouldPushISMPolicyAndUltrawarmEnabled);
    }

}
