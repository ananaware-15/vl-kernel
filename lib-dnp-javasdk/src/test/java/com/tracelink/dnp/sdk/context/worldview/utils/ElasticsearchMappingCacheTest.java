package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.utils.ResourceUtils;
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
@PrepareForTest({SchemasRepo.class})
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

        ElasticsearchMappingCache.getElasticsearchMappingCacheEntry(appName, schemaId, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null)
                .map(entry -> {
                    Mockito.verify(schemasRepo, Mockito.times(1))
                            .getESMappingsForApp(appName);
                    assertTrue(entry.getEsMapping().isEmpty());
                    assertTrue(entry.getMappingFieldsSet().isEmpty());
                    return entry;
                }).subscribe();
    }

    /**
     * Test retrieving an indexed field set from the SchemasRepo and parse it and cache it for future use.
     */
    @Test
    public void testGetIndexedFieldSetForBaseType_fromLocalCache() {
        String schemaId = "tlqe:dnpHike";
        String appName = "testApp";

        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        Set<String> expectedStoredFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "appName", "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "creationDateTime").collect(Collectors.toSet());
        Set<String> expectedMappingFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "dataVersion", "objectTypeSchemaVersion", "schemaVersion", "id", "lastUpdatedByUserId", "lastUpdatedDateTime", "createdByUserId", "appName", "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.conversion", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "creationDateTime").collect(Collectors.toSet());

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsForApp(appName))
                .thenReturn(Collections.singletonList(dnpHikeMapping));

        // 1st call - This call will parse and load schema into cache and then return it.
        ElasticsearchMappingCache.getElasticsearchMappingCacheEntry(appName, schemaId, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null)
                .map(entry -> {
                    Mockito.verify(schemasRepo, Mockito.times(1))
                            .getESMappingsForApp(appName);

                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());

                    assertEquals(expectedMappingFieldSet.size(), mappingFieldSet.size());
                    assertEquals(expectedMappingFieldSet, mappingFieldSet);

                    assertEquals(expectedStoredFieldSet.size(), storedFieldSet.size());
                    assertEquals(expectedStoredFieldSet, storedFieldSet);
                    return entry;
                }).subscribe();

        // 2nd call - This call will get ES Mapping from local cache
        ElasticsearchMappingCache.getElasticsearchMappingCacheEntry(appName, schemaId, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null)
                .map(entry -> {
                    Mockito.verify(schemasRepo, Mockito.times(1))
                            .getESMappingsForApp(appName);
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    assertEquals(expectedMappingFieldSet.size(), mappingFieldSet.size());
                    assertEquals(expectedMappingFieldSet, mappingFieldSet);

                    assertEquals(expectedStoredFieldSet.size(), storedFieldSet.size());
                    assertEquals(expectedStoredFieldSet, storedFieldSet);
                    return entry;
                }).subscribe();
    }
}