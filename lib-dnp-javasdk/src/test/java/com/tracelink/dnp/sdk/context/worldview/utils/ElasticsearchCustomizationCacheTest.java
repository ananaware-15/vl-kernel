package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.metadatamanager.getcustomandbasetypeschemaresponsev3.ActionBatchGetSchemaDetailsSubTypesTypeDef;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.fabric8.zjsonpatch.JsonDiff;
import io.reactivex.Maybe;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.Before;
import org.junit.Test;
import org.junit.FixMethodOrder;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.junit.runners.MethodSorters;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.mockito.invocation.InvocationOnMock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tracelink.dnp.sdk.context.ContextTestHelper.mockFeatureToggleClient;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.when;

/**
 * This class contains the unit tests for the {@link ElasticsearchCustomizationCache} class, which is used to parse & cache Elasticsearch mappings
 * Order of unit-test methods execution is critical here since it depends on application cache.
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({SchemasRepo.class, SubTypeUtils.class, ElasticsearchUtils.class, FeatureToggleClient.class})
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class ElasticsearchCustomizationCacheTest {

    @Mock
    private ContextLogger contextLogger;

    @Mock
    private SchemasRepo schemasRepo;

    @Mock
    private DnpContextRx dnpContextRx;

    @Before
    public void setUp() {
        mockFeatureToggleClient();
        PowerMockito.mockStatic(SchemasRepo.class);
        MockitoAnnotations.initMocks(this);
    }

    /**
     * Test that the indexed field set is empty if the Elasticsearch mapping is not found in the SchemasRepo.
     */
    @Test
    public void testA_GetIndexedFieldSet_esMappingNotFound() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        Integer schemaVersion = 1;

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(List.of());

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion,
                        null, null, contextLogger,
                        null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    assertTrue(entry.getEsMapping().isEmpty());
                    assertTrue(entry.getMappingFieldsSet().isEmpty());
                    return entry;
                }).blockingGet();
    }

    /**
     * Test retrieving an indexed field set from the SchemasRepo and parse it and cache it for future use.
     */
    @Test
    public void testB_testGetIndexedFieldSetForBaseType_fromLocalCache() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        Integer schemaVersion = 1;

        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        Set<String> expectedStoredFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "appName", "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "creationDateTime").collect(Collectors.toSet());
        Set<String> expectedMappingFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "dataVersion", "objectTypeSchemaVersion", "schemaVersion", "id", "lastUpdatedByUserId", "lastUpdatedDateTime", "createdByUserId", "appName", "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.conversion", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "creationDateTime").collect(Collectors.toSet());

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(List.of(Triple.of(schemaId, schemaVersion, dnpHikeMapping)));

        // 1st call - This call will parse and load schema into cache and then return it.
        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion, null,
                        null, contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Mockito.verify(schemasRepo, Mockito.times(1))
                            .getESMappingsWithSchemaInfo(appName);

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
                }).blockingGet();

        // 2nd call - This call will get ES Mapping from local cache
        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion,
                        null, null, contextLogger,
                        null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Mockito.verify(schemasRepo, Mockito.times(1))
                            .getESMappingsWithSchemaInfo(appName);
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
                }).blockingGet();
    }

    /**
     * Test retrieving an indexed field set from the SchemasRepo and parse it and cache it for future use.
     */
    @Test
    public void testC_testSolutionIdRequiredExceptionForValidSubtype_fromLocalCache() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        String subTypeName = "ext_dnpHikeSubtype";
        Integer schemaVersion = 1;

        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(Collections.singletonList(Triple.of(schemaId, schemaVersion, dnpHikeMapping)));

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion, subTypeName, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .test()
                .assertError(BadRequestException.class);
    }

    /**
     * Test retrieving an indexed field set from the SchemasRepo and parse it and cache it for future use.
     */
    @Test
    public void testD_testGetStoredFieldSetForValidSubtype_fromLocalCache() throws Exception {
        String schemaId = "tlqe:dnpYear";
        String appName = "tlqe";
        String subTypeName = "ext_dnpYearSubtypeCustom";
        String solutionId = "testSolutionId";
        Integer schemaVersion3 = 3;
        Integer schemaVersion4 = 4;

        String dnpYearMapping3 = ResourceUtils.loadResource("/elasticsearch/versioned_mappings/dnpYear_version3.mapping.json");
        String dnpYearMapping4 = ResourceUtils.loadResource("/elasticsearch/versioned_mappings/dnpYear_version4.mapping.json");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);

        ObjectMapper objectMapper = new ObjectMapper();
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpYearSubtypeCustom.json");
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        PowerMockito.doReturn(new AcknowledgedResponse(true))
                .when(ElasticsearchUtils.class, "makeMappingRequest",
                        any(), anyString(), any(), any());

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(List.of(
                        Triple.of(schemaId, schemaVersion3, dnpYearMapping3),
                        Triple.of(schemaId, schemaVersion4, dnpYearMapping4)));

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion3, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    assertTrue(!mappingFieldSet.stream().filter(element ->
                            element.endsWith("language")).collect(Collectors.toList()).isEmpty());
                    assertTrue(!storedFieldSet.stream().filter(element ->
                            element.endsWith("language")).collect(Collectors.toList()).isEmpty());
                    return entry;
                }).blockingGet();

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion4, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    assertTrue(!mappingFieldSet.stream().filter(element ->
                            element.endsWith("language")).collect(Collectors.toList()).isEmpty());
                    assertTrue(storedFieldSet.stream().filter(element ->
                            element.endsWith("language")).collect(Collectors.toList()).isEmpty());
                    return entry;
                }).blockingGet();

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion4,
                        subTypeName, solutionId, contextLogger,
                        null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    assertTrue(!mappingFieldSet.stream()
                            .filter(element ->
                                    element.endsWith("baselanguage_attributeNewInRedis"))
                            .collect(Collectors.toList()).isEmpty());
                    return entry;
                }).blockingGet();
    }

    /**
     * Test retrieving an indexed field set from the SchemasRepo and parse it and cache it for future use.
     */
    @Test
    public void testE_testGetStoredFieldSetForNullSubtype() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        String subTypeName = null;
        String solutionId = "testSolutionId";
        Integer schemaVersion = 1;

        Set<String> expectedBaseStoredFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "appName", "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "creationDateTime", "tlqe:dnpHike.fkProcessNetworkId").collect(Collectors.toSet());
        Set<String> expectedBaseMappingFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "dataVersion", "objectTypeSchemaVersion", "schemaVersion", "id", "lastUpdatedByUserId", "lastUpdatedDateTime", "createdByUserId", "appName", "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.conversion", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "creationDateTime").collect(Collectors.toSet());

        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);
        ObjectMapper objectMapper = new ObjectMapper();
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpHikeSubtype-response.json");
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        PowerMockito.doReturn(new AcknowledgedResponse(true))
                .when(ElasticsearchUtils.class, "makeMappingRequest",
                        any(), anyString(), any(), any());

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(Collections.singletonList(Triple.of(schemaId, schemaVersion, dnpHikeMapping)));
        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion, subTypeName, solutionId,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    assertEquals(expectedBaseMappingFieldSet.size(), mappingFieldSet.size());
                    assertEquals(expectedBaseMappingFieldSet, mappingFieldSet);

                    assertEquals(expectedBaseStoredFieldSet.size(), storedFieldSet.size());
                    assertEquals(expectedBaseStoredFieldSet, storedFieldSet);
                    return entry;
                }).blockingGet();
    }

    /**
     * Test retrieving an indexed field set from the SchemasRepo and parse it and cache it for future use.
     */
    @Test
    public void testF_testGetStoredFieldSetForEmptySubtype() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        String subTypeName = "";
        String solutionId = "testSolutionId";
        Integer schemaVersion = 1;

        Set<String> expectedBaseStoredFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "appName", "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "creationDateTime").collect(Collectors.toSet());
        Set<String> expectedBaseMappingFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "dataVersion", "objectTypeSchemaVersion", "schemaVersion", "id", "lastUpdatedByUserId", "lastUpdatedDateTime", "createdByUserId", "appName", "ownerId", "tlqe:dnpHike.notes.safetyMeasures", "objectType", "tlqe:dnpHike.notes.level", "dataspace", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.conversion", "tlqe:dnpHike.notes.height.value", "schemaId", "tlqe:dnpHike.name.translations.language", "contextualOwnerId", "tiebreakerId", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "creationDateTime").collect(Collectors.toSet());

        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);
        ObjectMapper objectMapper = new ObjectMapper();
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpHikeSubtype-response.json");
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        PowerMockito.doReturn(new AcknowledgedResponse(true))
                .when(ElasticsearchUtils.class, "makeMappingRequest",
                        any(), anyString(), any(), any());

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(Collections.singletonList(Triple.of(schemaId, schemaVersion, dnpHikeMapping)));
        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion, subTypeName, solutionId,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    assertEquals(expectedBaseMappingFieldSet.size(), mappingFieldSet.size());
                    assertEquals(expectedBaseMappingFieldSet, mappingFieldSet);

                    assertEquals(expectedBaseStoredFieldSet.size(), storedFieldSet.size());
                    assertEquals(expectedBaseStoredFieldSet, storedFieldSet);
                    return entry;
                }).blockingGet();

    }

    /**
     * Test retrieving an indexed field set consists of custom typedef with custom and standard attribute inside from the SchemasRepo and parse it such that standard fields inside custom typedef should not be skipped and cache it for future use.
     */
    @Test
    public void testG_testGetStoredFieldSetForValidSubtype_WithSubTypeHavingCustomTypeDefWithStdAttributes() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        String subTypeName = "ext_dnpHikeSubtypeCustom_1";
        String solutionId = "testSolutionId";
        Integer schemaVersion = 1;

        Set<String> expectedSubtypeStoredFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_CustomAttribute1", "tlqe:dnpHike.ext_membershipDetails.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_CustomAttribute12", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_customAttribute3", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_customAttribute4", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_CustomAttribute2","tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "tlqe:dnpHike.ext_membershipDetails.startDate", "tlqe:dnpHike.ext_membershipDetails.endDate").collect(Collectors.toSet());
        Set<String> expectedSubtypeMappingFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_CustomAttribute1", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_CustomAttribute2", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_customAttribute3", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_customAttribute4", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.conversion", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "tlqe:dnpHike.ext_membershipDetails.endDate", "tlqe:dnpHike.ext_membershipDetails.startDate", "tlqe:dnpHike.ext_membershipDetails.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_1_ext_CustomAttribute12").collect(Collectors.toSet());
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        String subTypeOutputMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHikeSubtypeCustom_1_Output.mapping.json");

        String subTypeMappingWithFinalCustomFields = "{\"properties\":{\"tlqe:dnpHike\":{\"properties\":{\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_CustomAttribute1\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_CustomAttribute2\":{\"index\":true,\"store\":false,\"type\":\"text\"},\"notes\":{\"properties\":{\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_customAttribute3\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_customAttribute4\":{\"index\":true,\"store\":false,\"type\":\"text\"}}}}}}}";

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);

        ObjectMapper objectMapper = new ObjectMapper();
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpHikeSubtypeCustom_1.json");
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        PowerMockito.doReturn(new AcknowledgedResponse(true))
                .when(ElasticsearchUtils.class, "makeMappingRequest",
                        any(), anyString(), any(), any());


        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(Collections.singletonList(Triple.of(schemaId, schemaVersion, dnpHikeMapping)));
        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion, subTypeName, solutionId,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    ElasticsearchUtils.makeMappingRequest(ESIndexTypeEnum.MUTABLE, subTypeMappingWithFinalCustomFields, null, contextLogger);
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    ObjectMapper mapper = new ObjectMapper();
                    JsonNode differenceInJsons = JsonDiff.asJson(mapper.readTree(entry.getEsMapping()),
                            mapper.readTree(subTypeOutputMapping));
                    assertTrue(differenceInJsons.isEmpty());
                    assertEquals(expectedSubtypeMappingFieldSet.size(), mappingFieldSet.size());
                    assertEquals(expectedSubtypeMappingFieldSet, mappingFieldSet);

                    assertEquals(expectedSubtypeStoredFieldSet.size(), storedFieldSet.size());
                    assertEquals(expectedSubtypeStoredFieldSet, storedFieldSet);
                    return entry;
                }).blockingGet();
    }

    /**
     * Test retrieving an indexed field set consists of custom typedef with custom typedef and standard attribute inside  from the SchemasRepo and parse it and cache it for future use.
     */
    @Test
    public void testH_testGetStoredFieldSetForValidSubtype_WithSubTypeHavingStdTypeDefInsideCustomTypeDef() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        String subTypeName = "ext_dnpHikeSubtypeCustom_2";
        String solutionId = "testSolutionId";
        Integer schemaVersion = 1;

        Set<String> expectedSubtypeStoredFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.ext_membershipDetails.std_attr_typedef.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_CustomAttribute_new","tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_CustomAttribute2", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_customAttribute4", "tlqe:dnpHike.ext_membershipDetails.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_CustomAttribute12", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_customAttribute3", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_CustomAttribute1", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_customAttribute3", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "tlqe:dnpHike.ext_membershipDetails.std_attr_typedef.startDate", "tlqe:dnpHike.ext_membershipDetails.standrad_att_leaf").collect(Collectors.toSet());
        Set<String> expectedSubtypeMappingFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_CustomAttribute1", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_CustomAttribute2", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_customAttribute3", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_customAttribute4", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.conversion", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "tlqe:dnpHike.ext_membershipDetails.std_attr_typedef.startDate", "tlqe:dnpHike.ext_membershipDetails.std_attr_typedef.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_CustomAttribute_new", "tlqe:dnpHike.ext_membershipDetails.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_2_ext_CustomAttribute12", "tlqe:dnpHike.ext_membershipDetails.standrad_att_leaf").collect(Collectors.toSet());
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        String subTypeOutputMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHikeSubtypeCustom_2_Output.mapping.json");

        String subTypeMappingWithFinalCustomFields = "{\"properties\":{\"tlqe:dnpHike\":{\"properties\":{\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_CustomAttribute1\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_CustomAttribute2\":{\"index\":true,\"store\":false,\"type\":\"text\"},\"notes\":{\"properties\":{\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_customAttribute3\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_customAttribute4\":{\"index\":true,\"store\":false,\"type\":\"text\"}}}}}}}";

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);

        ObjectMapper objectMapper = new ObjectMapper();
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpHikeSubtypeCustom_2.json");
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        PowerMockito.doReturn(new AcknowledgedResponse(true))
                .when(ElasticsearchUtils.class, "makeMappingRequest",
                        any(), anyString(), any(), any());


        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(Collections.singletonList(Triple.of(schemaId, schemaVersion, dnpHikeMapping)));
        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion, subTypeName, solutionId,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    ElasticsearchUtils.makeMappingRequest(ESIndexTypeEnum.MUTABLE, subTypeMappingWithFinalCustomFields, null, contextLogger);
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    ObjectMapper mapper = new ObjectMapper();
                    JsonNode differenceInJsons = JsonDiff.asJson(mapper.readTree(entry.getEsMapping()),
                            mapper.readTree(subTypeOutputMapping));
                    assertTrue(differenceInJsons.isEmpty());
                    assertEquals(expectedSubtypeMappingFieldSet.size(), mappingFieldSet.size());
                    assertEquals(expectedSubtypeMappingFieldSet, mappingFieldSet);

                    assertEquals(expectedSubtypeStoredFieldSet.size(), storedFieldSet.size());
                    assertEquals(expectedSubtypeStoredFieldSet, storedFieldSet);
                    return entry;
                }).blockingGet();
    }

    /**
     * Test retrieving an indexed field set consists of custom typedef containing non array custom typedef and standard attribute inside from the SchemasRepo, and parse it and cache it for future use.
     */
    @Test
    public void testI_testGetStoredFieldSetForValidSubtype_WithNonArrayCustomTypeDefWithCustomAndStdAttributes() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        String subTypeName = "ext_dnpHikeSubtypeCustom_3";
        String solutionId = "testSolutionId";
        Integer schemaVersion = 1;

        Set<String> expectedSubtypeStoredFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_CustomAttribute1", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_customAttribute3", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "tlqe:dnpHike.ext_membershipDetails_1.startDate",  "tlqe:dnpHike.ext_membershipDetails_1.endDate", "tlqe:dnpHike.ext_membershipDetails_1.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_CustomAttribute12", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_customAttribute4", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_CustomAttribute2").collect(Collectors.toSet());
        Set<String> expectedSubtypeMappingFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_CustomAttribute1", "tlqe:dnpHike.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_CustomAttribute2", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_customAttribute3", "tlqe:dnpHike.notes.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_customAttribute4", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.conversion", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local", "tlqe:dnpHike.ext_membershipDetails_1.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_CustomAttribute12", "tlqe:dnpHike.ext_membershipDetails_1.startDate",  "tlqe:dnpHike.ext_membershipDetails_1.endDate",  "tlqe:dnpHike.ext_membershipDetails_1.e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtypeCustom_3_ext_CustomAttribute12").collect(Collectors.toSet());
        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        String subTypeOutputMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHikeSubtypeCustom_3_Output.mapping.json");

        String subTypeMappingWithFinalCustomFields = "{\"properties\":{\"tlqe:dnpHike\":{\"properties\":{\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_CustomAttribute1\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_CustomAttribute2\":{\"index\":true,\"store\":false,\"type\":\"text\"},\"notes\":{\"properties\":{\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_customAttribute3\":{\"index\":true,\"store\":true,\"type\":\"text\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_dnpHikeSubtype_ext_customAttribute4\":{\"index\":true,\"store\":false,\"type\":\"text\"}}}}}}}";

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);

        ObjectMapper objectMapper = new ObjectMapper();
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpHikeSubtypeCustom_3.json");
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());

        PowerMockito.doReturn(new AcknowledgedResponse(true))
                .when(ElasticsearchUtils.class, "makeMappingRequest",
                        any(), anyString(), any(), any());


        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(Collections.singletonList(Triple.of(schemaId, schemaVersion, dnpHikeMapping)));
        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion, subTypeName, solutionId,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    ElasticsearchUtils.makeMappingRequest(ESIndexTypeEnum.MUTABLE, subTypeMappingWithFinalCustomFields, null, contextLogger);
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    ObjectMapper mapper = new ObjectMapper();
                    JsonNode differenceInJsons = JsonDiff.asJson(mapper.readTree(entry.getEsMapping()),
                            mapper.readTree(subTypeOutputMapping));
                    assertTrue(differenceInJsons.isEmpty());
                    assertEquals(expectedSubtypeMappingFieldSet.size(), mappingFieldSet.size());
                    assertEquals(expectedSubtypeMappingFieldSet, mappingFieldSet);

                    assertEquals(expectedSubtypeStoredFieldSet.size(), storedFieldSet.size());
                    assertEquals(expectedSubtypeStoredFieldSet, storedFieldSet);
                    return entry;
                }).blockingGet();
    }

    @Test
    public void testJ_testSubTypeWithoutCustomFieldsForValidSubtype() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        String subTypeName = "ext_dnpHikeSubtype";
        String solutionId = "testSolutionId";
        Integer schemaVersion = 1;

        Set<String> expectedSubtypeStoredFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local").collect(Collectors.toSet());
        Set<String> expectedSubtypeMappingFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.fkProcessNetworkId", "tlqe:dnpHike.notes.height.conversion", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local").collect(Collectors.toSet());

        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);

        ObjectMapper objectMapper = new ObjectMapper();
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpHikeSubtypeWithoutCustomFields.json");
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        PowerMockito.doReturn(new AcknowledgedResponse(true))
                .when(ElasticsearchUtils.class, "makeMappingRequest",
                        any(), anyString(), any(), any());

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(Collections.singletonList(Triple.of(schemaId, schemaVersion, dnpHikeMapping)));
        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion, subTypeName, solutionId,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    assertEquals(expectedSubtypeMappingFieldSet.size(), mappingFieldSet.size());
                    assertEquals(expectedSubtypeMappingFieldSet, mappingFieldSet);

                    assertEquals(expectedSubtypeStoredFieldSet.size(), storedFieldSet.size());
                    assertEquals(expectedSubtypeStoredFieldSet, storedFieldSet);
                    return entry;
                }).blockingGet();
    }

    @Test
    public void testK_testSubTypeWithoutCustomFieldsForValidSubtypeWithFFON() throws Exception {
        String schemaId = "tlqe:dnpHike";
        String appName = "tlqe";
        String subTypeName = "ext_dnpHikeSubtype";
        String solutionId = "testSolutionId";
        Integer schemaVersion = 1;

        Set<String> expectedSubtypeStoredFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local").collect(Collectors.toSet());
        Set<String> expectedSubtypeMappingFieldSet = Stream.of("tlqe:dnpHike.fkPartnerNetworkNodeId", "tlqe:dnpHike.name.translations.value", "tlqe:dnpHike.notes.safetyMeasures", "tlqe:dnpHike.notes.level", "tlqe:dnpHike.notes.height.value", "tlqe:dnpHike.name.translations.language", "tlqe:dnpHike.address", "tlqe:dnpHike.name.local").collect(Collectors.toSet());

        String dnpHikeMapping = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHike.mapping.json");
        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);

        ObjectMapper objectMapper = new ObjectMapper();
        String redisResponse = ResourceUtils.loadResource("/redis/"
                + "SMDM_CUSTOMIZATION_TABLE-dnpHikeSubtypeWithoutCustomFields.json");
        ActionBatchGetSchemaDetailsSubTypesTypeDef actionBatchGetSchemaDetailsSubTypesTypeDef
                = objectMapper.readValue(redisResponse, ActionBatchGetSchemaDetailsSubTypesTypeDef.class);
        PowerMockito.doReturn(Maybe.just(actionBatchGetSchemaDetailsSubTypesTypeDef))
                .when(SubTypeUtils.class, "getSubTypeFromRedisWithSubTypeName",
                        anyString(), anyString(), anyString(), any(), any());
        PowerMockito.doReturn(new AcknowledgedResponse(true))
                .when(ElasticsearchUtils.class, "makeMappingRequest",
                        any(), anyString(), any(), any());

        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(true);

        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(Collections.singletonList(Triple.of(schemaId, schemaVersion, dnpHikeMapping)));
        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion, subTypeName, solutionId,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    assertEquals(expectedSubtypeMappingFieldSet.size(), mappingFieldSet.size());
                    assertEquals(expectedSubtypeMappingFieldSet, mappingFieldSet);

                    assertEquals(expectedSubtypeStoredFieldSet.size(), storedFieldSet.size());
                    assertEquals(expectedSubtypeStoredFieldSet, storedFieldSet);
                    return entry;
                }).blockingGet();
    }

    @Test
    public void testL_testMappingFieldSetForAddedFieldInSameBaseTypeDifferentVersions() throws Exception {
        String schemaId = "tlqe:dnpYear";
        String appName = "tlqe";
        Integer schemaVersion1 = 1;
        Integer schemaVersion2 = 2;

        String dnpYearMapping1 = ResourceUtils.loadResource("/elasticsearch/versioned_mappings/dnpYear_version1.mapping.json");
        String dnpYearMapping2 = ResourceUtils.loadResource("/elasticsearch/versioned_mappings/dnpYear_version2.mapping.json");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);
        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(List.of(
                        Triple.of(schemaId, schemaVersion1, dnpYearMapping1),
                        Triple.of(schemaId, schemaVersion2, dnpYearMapping2)));

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion1, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    assertTrue(mappingFieldSet.stream().filter(element ->
                            element.contains("safetyMeasures_Version2")).collect(Collectors.toList()).isEmpty());
                    return entry;
                }).blockingGet();

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion2, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    assertTrue(!mappingFieldSet.stream().filter(element ->
                            element.contains("safetyMeasures_Version2")).collect(Collectors.toList()).isEmpty());
                    return entry;
                }).blockingGet();
    }

    @Test
    public void testM_testMappingFieldSetForRemovedFieldSameBaseTypeDifferentVersions() throws Exception {
        String schemaId = "tlqe:dnpYear";
        String appName = "tlqe";
        Integer schemaVersion2 = 2;
        Integer schemaVersion3 = 3;

        String dnpYearMapping2 = ResourceUtils.loadResource("/elasticsearch/versioned_mappings/dnpYear_version2.mapping.json");
        String dnpYearMapping3 = ResourceUtils.loadResource("/elasticsearch/versioned_mappings/dnpYear_version3.mapping.json");

        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);
        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(List.of(
                        Triple.of(schemaId, schemaVersion2, dnpYearMapping2),
                        Triple.of(schemaId, schemaVersion3, dnpYearMapping3)));

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion2, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    assertTrue(!mappingFieldSet.stream().filter(element ->
                            element.contains("conversion")).collect(Collectors.toList()).isEmpty());
                    return entry;
                }).blockingGet();

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion3, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    assertTrue(mappingFieldSet.stream().filter(element ->
                            element.contains("conversion")).collect(Collectors.toList()).isEmpty());
                    return entry;
                }).blockingGet();
    }

    @Test
    public void testN_testMappingFieldSetForConflictingFieldSameBaseTypeDifferentVersions() throws Exception {
        String schemaId = "tlqe:dnpYear";
        String appName = "tlqe";
        Integer schemaVersion3 = 3;
        Integer schemaVersion4 = 4;

        String dnpYearMapping3 = ResourceUtils.loadResource("/elasticsearch/versioned_mappings/dnpYear_version3.mapping.json");
        String dnpYearMapping4 = ResourceUtils.loadResource("/elasticsearch/versioned_mappings/dnpYear_version4.mapping.json");


        PowerMockito.mockStatic(SubTypeUtils.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(SchemasRepo.class, InvocationOnMock::callRealMethod);
        PowerMockito.mockStatic(ElasticsearchUtils.class, InvocationOnMock::callRealMethod);
        when(SchemasRepo.getInstance(null, contextLogger))
                .thenReturn(schemasRepo);
        when(schemasRepo.getESMappingsWithSchemaInfo(appName))
                .thenReturn(List.of(
                        Triple.of(schemaId, schemaVersion3, dnpYearMapping3),
                        Triple.of(schemaId, schemaVersion4, dnpYearMapping4)));

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion3, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    assertTrue(!mappingFieldSet.stream().filter(element ->
                            element.endsWith("language")).collect(Collectors.toList()).isEmpty());
                    assertTrue(!storedFieldSet.stream().filter(element ->
                            element.endsWith("language")).collect(Collectors.toList()).isEmpty());
                    return entry;
                }).blockingGet();

        ElasticsearchCustomizationCache.getElasticsearchMappingCacheEntry(appName, schemaId, schemaVersion4, null, null,
                        contextLogger, null, ESIndexTypeEnum.MUTABLE, null, dnpContextRx, null)
                .map(entry -> {
                    Set<String> mappingFieldSet = entry.getMappingFieldsSet().stream()
                            .map(mappingFields -> mappingFields.getLeft())
                            .collect(Collectors.toSet());
                    Set<String> storedFieldSet = entry.getMappingFieldsSet().stream()
                            .filter(storeAndNonStoreFields ->
                                    storeAndNonStoreFields.getRight() == true)
                            .map(storedFields -> storedFields.getLeft())
                            .collect(Collectors.toSet());
                    assertTrue(!mappingFieldSet.stream().filter(element ->
                            element.endsWith("language")).collect(Collectors.toList()).isEmpty());
                    assertTrue(storedFieldSet.stream().filter(element ->
                            element.endsWith("language")).collect(Collectors.toList()).isEmpty());
                    return entry;
                }).blockingGet();
    }

}