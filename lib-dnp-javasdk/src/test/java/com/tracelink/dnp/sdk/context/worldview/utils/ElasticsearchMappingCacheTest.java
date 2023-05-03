package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.utils.ResourceUtils;
import io.reactivex.Maybe;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.when;

/**
 * This class contains the unit tests for the {@link ElasticsearchMappingCache} class, which is used to parse & cache Elasticsearch mappings
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ SchemasRepo.class})
public class ElasticsearchMappingCacheTest {

    @Mock
    private ContextLogger contextLogger;

    @Mock
    private SchemasRepo schemasRepo;

    @Before
    public void setUp() {
        PowerMockito.mockStatic(SchemasRepo.class);
        MockitoAnnotations.initMocks(this);
    }

    /**
     * Test retrieving an indexed field set from the SchemasRepo and parse it and cache it for future use.
     */
    @Test
    public void testGetIndexedFieldSet_fromSchemaRepo() {
        String schemaId = "tlqe:dnpHike";
        String appName = "testApp";

        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        Set<String> expectedIndexedFields = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "appName" , "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.name.local").collect(Collectors.toSet());

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsForApp(appName))
                .thenReturn(Collections.singletonList(dnpHikeMapping));

        Maybe<Set<String>> indexedFieldSetSingle = ElasticsearchMappingCache.getIndexedFieldSet(schemaId, appName, contextLogger);

        Mockito.verify(schemasRepo, Mockito.times(1)).getESMappingsForApp(appName);
        assertEquals(expectedIndexedFields.size(), indexedFieldSetSingle.blockingGet().size());
        assertEquals(expectedIndexedFields, indexedFieldSetSingle.blockingGet());
    }

    /**
     * Test that the indexed field set is empty if the Elasticsearch mapping is not found in the SchemasRepo.
     */
    @Test
    public void testGetIndexedFieldSet_esMappingNotFound() {
        String schemaId = "tlqe:dnpHike";
        String appName = "testApp";

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsForApp(appName))
                .thenReturn(List.of());

        // This call will parse and load schema into cache and then return it.
        Maybe<Set<String>> indexedFieldSetSingle = ElasticsearchMappingCache.getIndexedFieldSet(schemaId, appName, contextLogger);
        Mockito.verify(schemasRepo, Mockito.times(1)).getESMappingsForApp(appName);
        // Check for mapping is empty
        assertTrue(indexedFieldSetSingle.blockingGet().isEmpty());
    }

    /**
     * Test retrieving an indexed field set from cache on 2nd call
     */
    @Test
    public void testGetIndexedFieldSet_fromLocalCache() {
        String schemaId = "tlqe:dnpHike";
        String appName = "testApp";

        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        Set<String> expectedIndexedFields = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "appName" , "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.name.local").collect(Collectors.toSet());

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsForApp(appName))
                .thenReturn(Collections.singletonList(dnpHikeMapping));

        Maybe<Set<String>> indexedFieldSetSingle1 = ElasticsearchMappingCache.getIndexedFieldSet(schemaId, appName, contextLogger);

        // 1st call - This call will parse and load schema into cache and then return it.
        Mockito.verify(schemasRepo, Mockito.times(1)).getESMappingsForApp(appName);
        assertEquals(expectedIndexedFields.size(), indexedFieldSetSingle1.blockingGet().size());
        assertEquals(expectedIndexedFields, indexedFieldSetSingle1.blockingGet());

        // 2nd call - This call will get ES Mapping from local cache
        Maybe<Set<String>> indexedFieldSetSingle2 = ElasticsearchMappingCache.getIndexedFieldSet(schemaId, appName, contextLogger);
        Mockito.verify(schemasRepo, Mockito.times(1)).getESMappingsForApp(appName);
        assertEquals(expectedIndexedFields.size(), indexedFieldSetSingle2.blockingGet().size());
        assertEquals(expectedIndexedFields, indexedFieldSetSingle2.blockingGet());
    }

}
