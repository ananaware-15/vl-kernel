package com.tracelink.dnp.sdk.context.rx;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.transport.EventClientBase;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.factory.LakehouseClientRxFactory;
import com.tracelink.dnp.sdk.context.worldview.result.ExtensibleWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.LakehouseClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.util.schema.SchemaUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.reflect.Whitebox;

import java.util.Collections;
import java.util.Arrays;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.tracelink.dnp.sdk.context.SchemasRepo.LH_SCHEMAS_KEY;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertNotNull;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.times;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({DnpContextRxImpl.class, SchemaUtils.class, SchemasRepo.class, AwsHub.class,
        LakehouseClientRxFactory.class, EnvironmentUtils.class, LakehouseSchemaUtils.class, WvUtils.class})
public class DnpContextRxImplTest extends ContextTestHelper {

    @Before
    public void before() throws Exception {
        super.beforeEach();
        mockFeatureToggleClient();
    }

    @Test
    public void testCopyConstructorSuccess() {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        DnpContextRxImpl copy = new DnpContextRxImpl(source, logger);
        assertThat(copy.log(), is(logger));

        EventClientRx eventClient = copy.transport().events();
        ContextLogger eventLogger =
                Whitebox.getInternalState(eventClient, ContextLogger.class, EventClientBase.class);
        assertThat(eventLogger, is(logger));

        HeadersInternalRequestHeaderV2 headers =
                Whitebox.getInternalState(eventClient, HeadersInternalRequestHeaderV2.class, EventClientBase.class);
        assertThat(headers.getLicensePlate(), is(logger.getLicensePlate()));

        MessageClientRx messageClient = copy.transport().messages();
        ContextLogger messageLogger =
                Whitebox.getInternalState(messageClient, ContextLogger.class, MessageClientBase.class);
        assertThat(messageLogger, is(logger));

        headers = Whitebox.getInternalState(messageClient, HeadersInternalRequestHeaderV2.class, MessageClientBase.class);
        assertThat(headers.getLicensePlate(), is(logger.getLicensePlate()));

        MetricRegistry metricRegistry =
                Whitebox.getInternalState(copy.transport().messages(), MetricRegistry.class, MessageClientBase.class);
        assertNotNull(metricRegistry);

        TLContext context =
                Whitebox.getInternalState(copy.transport().messages(), TLContext.class, MessageClientBase.class);
        assertNotNull(context);
    }

    @Test
    public void testGetExtensibleClientBuildsRequestedType() throws Exception {
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        var headers = Mockito.mock(com.tracelink.dnp.api.context.headers.Headers.class);
        var eventHeaders = Mockito.mock(com.tracelink.dnp.api.context.headers.EventHeaders.class);
        var tokenClient = Mockito.mock(com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient.class);
        var solutionClient = Mockito.mock(com.tracelink.dnp.api.context.solution.SolutionClient.class);

        Mockito.when(dnpContextRx.headers()).thenReturn(headers);
        Mockito.when(headers.event()).thenReturn(eventHeaders);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(dnpContextRx.solution()).thenReturn(solutionClient);

        ExtensibleClientRx client = Whitebox.invokeMethod(DnpContextRxImpl.class,
                "getExtensibleClient",
                vertx,
                moduleContext,
                tokenClient,
                redisClient,
                dnpContextRx,
                false);

        assertThat(client, notNullValue());
        assertThat(client.upsert("payload", com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext.builder().build()).blockingGet(),
                instanceOf(ExtensibleWriteResultImpl.class));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testCopyConstructorFailure() {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));

        // Overwrite internal variables with null
        List<String> fieldsToNull = Arrays.asList("policyClient", "secretClient");
        fieldsToNull.forEach(field -> Whitebox.setInternalState(source, field, (Object) null));

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        try {
            new DnpContextRxImpl(source, logger);
        } catch (IllegalArgumentException ex) {
            assertThat(ex.getMessage(), is("Context missing fields: " + fieldsToNull));
            throw ex;
        }
    }

    @Test
    public void testProcessLakehouseSchemasSuccess() throws Exception {
        DnpContextRxImpl contextSpy = PowerMockito.spy(new DnpContextRxImpl(createBuilder()));
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        Map<String, String> schemas = Collections.singletonMap("lakehouse/s1", "{\"schema\":\"value\"}");

        PowerMockito.doReturn(Single.just(schemas))
                .when(contextSpy, "loadAllSchemasFromRedisToSchemasRepo", redisClient, dnpContextRx);
        PowerMockito.doReturn(Completable.complete())
                .when(contextSpy, "insertLakehouseSchemasInRepo", eq(schemas), same(vertx), same(dnpContextRx),
                        same(moduleContext));
        PowerMockito.doReturn(Completable.complete())
                .when(contextSpy, "createLakehouseDbTables", same(vertx), same(moduleContext), same(dnpContextRx));

        Whitebox.invokeMethod(contextSpy, "processLakehouseSchemas", vertx, moduleContext, redisClient, dnpContextRx);

        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("loadAllSchemasFromRedisToSchemasRepo", redisClient, dnpContextRx);
        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("insertLakehouseSchemasInRepo", schemas, vertx, dnpContextRx, moduleContext);
        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("createLakehouseDbTables", vertx, moduleContext, dnpContextRx);
    }

    @Test
    public void testProcessLakehouseSchemasStopsWhenLoadAllSchemasFails() throws Exception {
        DnpContextRxImpl contextSpy = PowerMockito.spy(new DnpContextRxImpl(createBuilder()));
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        RuntimeException expectedException = new RuntimeException("expected load failure");

        PowerMockito.doReturn(Single.error(expectedException))
                .when(contextSpy, "loadAllSchemasFromRedisToSchemasRepo", redisClient, dnpContextRx);

        Whitebox.invokeMethod(contextSpy, "processLakehouseSchemas", vertx, moduleContext, redisClient, dnpContextRx);

        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("loadAllSchemasFromRedisToSchemasRepo", redisClient, dnpContextRx);
        PowerMockito.verifyPrivate(contextSpy, times(0))
                .invoke("insertLakehouseSchemasInRepo", Mockito.anyMap(), Mockito.any(), Mockito.any(), Mockito.any());
        PowerMockito.verifyPrivate(contextSpy, times(0))
                .invoke("createLakehouseDbTables", Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(contextLogger, times(1)).error("unexpected error", expectedException);
    }

    @Test
    public void testProcessLakehouseSchemasContinuesWhenInsertFailsForOneSchemaEntry() throws Exception {
        DnpContextRxImpl contextSpy = PowerMockito.spy(new DnpContextRxImpl(createBuilder()));
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        Map<String, String> schemas = Map.of(
                "lakehouse/s1", "{\"schema\":\"valid\"}",
                "lakehouse/s2", "{\"schema\":\"invalid\"}"
        );
        RuntimeException expectedException = new RuntimeException("failed to append schema for lakehouse/s2");

        PowerMockito.doReturn(Single.just(schemas))
                .when(contextSpy, "loadAllSchemasFromRedisToSchemasRepo", redisClient, dnpContextRx);
        PowerMockito.doReturn(Completable.error(expectedException))
                .when(contextSpy, "insertLakehouseSchemasInRepo", eq(schemas), same(vertx), same(dnpContextRx),
                        same(moduleContext));
        PowerMockito.doReturn(Completable.complete())
                .when(contextSpy, "createLakehouseDbTables", same(vertx), same(moduleContext), same(dnpContextRx));

        Whitebox.invokeMethod(contextSpy, "processLakehouseSchemas", vertx, moduleContext, redisClient, dnpContextRx);

        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("loadAllSchemasFromRedisToSchemasRepo", redisClient, dnpContextRx);
        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("insertLakehouseSchemasInRepo", schemas, vertx, dnpContextRx, moduleContext);
        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("createLakehouseDbTables", vertx, moduleContext, dnpContextRx);
        Mockito.verify(contextLogger, times(1)).error("insertLakehouseSchemasInRepo failed", expectedException);
    }

    @Test
    public void testLoadAllSchemasFromRedisToSchemasRepoSuccessFiltersEmptyAndFailedSchemas() throws Exception {
        DnpContextRxImpl context = new DnpContextRxImpl(createBuilder());
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(redisClient.init()).thenReturn(Single.just(tlRedisClient));

        RuntimeException expectedException = new RuntimeException("schema load failed");

        PowerMockito.mockStatic(LakehouseSchemaUtils.class);
        PowerMockito.when(LakehouseSchemaUtils.getAllLakehouseSchemaIds(tlRedisClient, contextLogger))
                .thenReturn(Single.just(Arrays.asList("s1", "s2", "s3")));
        PowerMockito.when(LakehouseSchemaUtils.getBaseSchemaFromRedisForLakehouse(tlRedisClient, "s1", contextLogger))
                .thenReturn(Single.just("{\"schema\":\"valid\"}"));
        PowerMockito.when(LakehouseSchemaUtils.getBaseSchemaFromRedisForLakehouse(tlRedisClient, "s2", contextLogger))
                .thenReturn(Single.just(""));
        PowerMockito.when(LakehouseSchemaUtils.getBaseSchemaFromRedisForLakehouse(tlRedisClient, "s3", contextLogger))
                .thenReturn(Single.error(expectedException));

        @SuppressWarnings("unchecked")
        Single<Map<String, String>> resultSingle = Whitebox.invokeMethod(context, "loadAllSchemasFromRedisToSchemasRepo",
                redisClient, dnpContextRx);
        Map<String, String> result = resultSingle.blockingGet();

        assertThat(result.size(), is(1));
        assertThat(result, hasEntry(LH_SCHEMAS_KEY + "/s1", "{\"schema\":\"valid\"}"));
        Mockito.verify(contextLogger, times(1)).error("failed to get schema for id={}", "s3", expectedException);
    }

    @Test
    public void testLoadAllSchemasFromRedisToSchemasRepoReturnsEmptyMapWhenSchemaIdsFail() throws Exception {
        DnpContextRxImpl context = new DnpContextRxImpl(createBuilder());
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(redisClient.init()).thenReturn(Single.just(tlRedisClient));

        RuntimeException expectedException = new RuntimeException("schema ids failed");

        PowerMockito.mockStatic(LakehouseSchemaUtils.class);
        PowerMockito.when(LakehouseSchemaUtils.getAllLakehouseSchemaIds(tlRedisClient, contextLogger))
                .thenReturn(Single.error(expectedException));

        @SuppressWarnings("unchecked")
        Single<Map<String, String>> resultSingle = Whitebox.invokeMethod(context, "loadAllSchemasFromRedisToSchemasRepo",
                redisClient, dnpContextRx);
        Map<String, String> result = resultSingle.blockingGet();

        assertThat(result, is(Collections.emptyMap()));
        Mockito.verify(contextLogger, times(1)).error("failed to get lakehouse schemaids", expectedException);
    }

    @Test
    public void testLoadAllSchemasFromRedisToSchemasRepoPropagatesRedisInitFailure() throws Exception {
        DnpContextRxImpl context = new DnpContextRxImpl(createBuilder());
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        RuntimeException expectedException = new RuntimeException("redis init failed");
        Mockito.when(redisClient.init()).thenReturn(Single.error(expectedException));

        @SuppressWarnings("unchecked")
        Single<Map<String, String>> resultSingle = Whitebox.invokeMethod(context, "loadAllSchemasFromRedisToSchemasRepo",
                redisClient, dnpContextRx);

        try {
            resultSingle.blockingGet();
        } catch (RuntimeException ex) {
            assertThat(ex, is(expectedException));
        }

        Mockito.verify(contextLogger, times(1)).error("failed to get tlrediscClient", expectedException);
    }

    @Test
    public void testInsertLakehouseSchemasInRepoSuccess() throws Exception {
        DnpContextRxImpl context = new DnpContextRxImpl(createBuilder());
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        @SuppressWarnings("unchecked")
        SchemasRepo schemasRepo = Mockito.mock(SchemasRepo.class);
        Map<String, String> schemas = Collections.singletonMap(LH_SCHEMAS_KEY + "/s1", "{\"schema\":\"valid\"}");

        PowerMockito.mockStatic(SchemasRepo.class);
        PowerMockito.when(SchemasRepo.getInstance(vertx, contextLogger)).thenReturn(schemasRepo);
        Mockito.when(schemasRepo.appendSchemasForApp(moduleContext.getApplicationName(), schemas, moduleContext))
                .thenReturn(Completable.complete());

        @SuppressWarnings("unchecked")
        Completable result = Whitebox.invokeMethod(context, "insertLakehouseSchemasInRepo",
                schemas, vertx, dnpContextRx, moduleContext);

        result.blockingAwait();

        PowerMockito.verifyStatic(SchemasRepo.class, times(1));
        SchemasRepo.getInstance(vertx, contextLogger);
        Mockito.verify(schemasRepo, times(1))
                .appendSchemasForApp(moduleContext.getApplicationName(), schemas, moduleContext);
        Mockito.verify(contextLogger, times(1)).debug("insertLakehouseSchemasInRepo: {}", schemas);
    }

    @Test
    public void testCreateLakehouseDbTablesSuccess() throws Exception {
        DnpContextRxImpl contextSpy = PowerMockito.spy(new DnpContextRxImpl(createBuilder()));
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        AwsHub awsHub = Mockito.mock(AwsHub.class);
        ClientSchemaManager schemaManager = Mockito.mock(ClientSchemaManager.class);
        LakehouseClientRxFactory lakehouseClientRxFactory = Mockito.mock(LakehouseClientRxFactory.class);
        LakehouseClientRxImpl lakehouseClientRx = Mockito.mock(LakehouseClientRxImpl.class);
        Schema schema = Mockito.mock(Schema.class);

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(schema.getSchemaId()).thenReturn("schema-1");
        Mockito.when(schemaManager.getAllSchemas()).thenReturn(Set.of(schema));

        PowerMockito.mockStatic(AwsHub.class);
        PowerMockito.mockStatic(WvUtils.class);
        PowerMockito.when(AwsHub.getInstance(vertx, moduleContext, contextLogger)).thenReturn(awsHub);
        PowerMockito.when(WvUtils.getLakehouseUserDetails(WvUtils.LH_ADMIN_USER, dnpContextRx))
                .thenReturn(Single.just("password"));
        Mockito.when(awsHub.getSchemaValidator(SchemaType.LAKEHOUSE)).thenReturn(schemaManager);

        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getLakeHouseHost()).thenReturn("host");
        PowerMockito.when(EnvironmentUtils.getLakeHousePort()).thenReturn(3306);

        PowerMockito.whenNew(LakehouseClientRxFactory.class)
                .withArguments(contextLogger, dnpContextRx)
                .thenReturn(lakehouseClientRxFactory);
        Mockito.when(lakehouseClientRxFactory.createAdminClient(vertx, "host", 3306, WvUtils.LH_ADMIN_USER, "password"))
                .thenReturn(lakehouseClientRx);

        PowerMockito.doReturn(Single.just(true))
                .when(contextSpy, "checkAndCreateLakehouseDb", lakehouseClientRx, schema, dnpContextRx);
        PowerMockito.doReturn(Single.just(true))
                .when(contextSpy, "checkAndCreateLakehouseTable", lakehouseClientRx, schema, dnpContextRx);

        Completable result = Whitebox.invokeMethod(contextSpy, "createLakehouseDbTables", vertx, moduleContext,
                dnpContextRx);

        result.blockingAwait();

        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("checkAndCreateLakehouseDb", lakehouseClientRx, schema, dnpContextRx);
        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("checkAndCreateLakehouseTable", lakehouseClientRx, schema, dnpContextRx);
        Mockito.verify(contextLogger, times(1)).debug("Schemas for lakehouse size :{}", 1);
        Mockito.verify(contextLogger, times(1)).debug("createLakehouseDbTables Success id={}", "schema-1");
    }

    @Test
    public void testCreateLakehouseDbTablesContinuesWhenDbOrTableCreationFails() throws Exception {
        DnpContextRxImpl contextSpy = PowerMockito.spy(new DnpContextRxImpl(createBuilder()));
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        AwsHub awsHub = Mockito.mock(AwsHub.class);
        ClientSchemaManager schemaManager = Mockito.mock(ClientSchemaManager.class);
        LakehouseClientRxFactory lakehouseClientRxFactory = Mockito.mock(LakehouseClientRxFactory.class);
        LakehouseClientRxImpl lakehouseClientRx = Mockito.mock(LakehouseClientRxImpl.class);
        Schema schemaWithDbFailure = Mockito.mock(Schema.class);
        Schema schemaWithTableFailure = Mockito.mock(Schema.class);
        RuntimeException dbException = new RuntimeException("db failure");
        RuntimeException tableException = new RuntimeException("table failure");

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(schemaWithDbFailure.getSchemaId()).thenReturn("schema-db-failure");
        Mockito.when(schemaWithTableFailure.getSchemaId()).thenReturn("schema-table-failure");
        Mockito.when(schemaManager.getAllSchemas()).thenReturn(Set.of(schemaWithDbFailure, schemaWithTableFailure));

        PowerMockito.mockStatic(AwsHub.class);
        PowerMockito.mockStatic(WvUtils.class);
        PowerMockito.when(AwsHub.getInstance(vertx, moduleContext, contextLogger)).thenReturn(awsHub);
        PowerMockito.when(WvUtils.getLakehouseUserDetails(WvUtils.LH_ADMIN_USER, dnpContextRx))
                .thenReturn(Single.just("password"));
        Mockito.when(awsHub.getSchemaValidator(SchemaType.LAKEHOUSE)).thenReturn(schemaManager);

        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getLakeHouseHost()).thenReturn("host");
        PowerMockito.when(EnvironmentUtils.getLakeHousePort()).thenReturn(3306);

        PowerMockito.whenNew(LakehouseClientRxFactory.class)
                .withArguments(contextLogger, dnpContextRx)
                .thenReturn(lakehouseClientRxFactory);
        Mockito.when(lakehouseClientRxFactory.createAdminClient(vertx, "host", 3306, WvUtils.LH_ADMIN_USER, "password"))
                .thenReturn(lakehouseClientRx);

        PowerMockito.doReturn(Single.error(dbException))
                .when(contextSpy, "checkAndCreateLakehouseDb", lakehouseClientRx, schemaWithDbFailure, dnpContextRx);
        PowerMockito.doReturn(Single.just(true))
                .when(contextSpy, "checkAndCreateLakehouseTable", lakehouseClientRx, schemaWithDbFailure, dnpContextRx);
        PowerMockito.doReturn(Single.just(true))
                .when(contextSpy, "checkAndCreateLakehouseDb", lakehouseClientRx, schemaWithTableFailure, dnpContextRx);
        PowerMockito.doReturn(Single.error(tableException))
                .when(contextSpy, "checkAndCreateLakehouseTable",
                        lakehouseClientRx, schemaWithTableFailure, dnpContextRx);

        Completable result = Whitebox.invokeMethod(contextSpy, "createLakehouseDbTables", vertx, moduleContext,
                dnpContextRx);

        result.blockingAwait();

        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("checkAndCreateLakehouseDb", lakehouseClientRx, schemaWithDbFailure, dnpContextRx);
        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("checkAndCreateLakehouseTable", lakehouseClientRx, schemaWithDbFailure, dnpContextRx);
        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("checkAndCreateLakehouseDb", lakehouseClientRx, schemaWithTableFailure, dnpContextRx);
        PowerMockito.verifyPrivate(contextSpy, times(1))
                .invoke("checkAndCreateLakehouseTable", lakehouseClientRx, schemaWithTableFailure, dnpContextRx);
        Mockito.verify(contextLogger, times(1))
                .error("checkAndCreateLakehouseDb failed for id={}", "schema-db-failure", dbException);
        Mockito.verify(contextLogger, times(1))
                .error("checkAndCreateLakehouseTable fail schema=schema-table-failure", tableException);
        Mockito.verify(contextLogger, times(1))
                .debug("createLakehouseDbTables Success id={}", "schema-db-failure");
        Mockito.verify(contextLogger, times(1))
                .debug("createLakehouseDbTables Success id={}", "schema-table-failure");
    }

    @Test
    public void testGetLakehouseUsesSecretBackedDmlUser() throws Exception {
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        SecretClientRx secretClientRx = Mockito.mock(SecretClientRx.class);
        LakehouseClientRxFactory lakehouseClientRxFactory = Mockito.mock(LakehouseClientRxFactory.class);
        LakehouseClientRxImpl lakehouseClientRx = Mockito.mock(LakehouseClientRxImpl.class);

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);
        Mockito.when(dnpContextRx.secret()).thenReturn(secretClientRx);
        Mockito.when(secretClientRx.getGlobalSecret(WvUtils.LH_SECRET_SUBPATH, WvUtils.LH_DML_USER))
                .thenReturn(Single.just("dml-secret"));

        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getLakeHouseHost()).thenReturn("host");
        PowerMockito.when(EnvironmentUtils.getLakeHousePort()).thenReturn(3306);

        PowerMockito.whenNew(LakehouseClientRxFactory.class)
                .withArguments(contextLogger, dnpContextRx)
                .thenReturn(lakehouseClientRxFactory);
        Mockito.when(lakehouseClientRxFactory.createClient(vertx, "host", 3306, WvUtils.LH_DML_USER, "dml-secret"))
                .thenReturn(lakehouseClientRx);

        @SuppressWarnings("unchecked")
        Single<LakehouseClientRxImpl> result = Whitebox.invokeMethod(DnpContextRxImpl.class, "getLakehouse",
                vertx, contextLogger, dnpContextRx, null);

        assertThat(result.blockingGet(), is(sameInstance(lakehouseClientRx)));
        Mockito.verify(secretClientRx, times(1))
                .getGlobalSecret(WvUtils.LH_SECRET_SUBPATH, WvUtils.LH_DML_USER);
    }

    @Test
    public void testCheckAndCreateLakehouseDbSuccess() throws Exception {
        DnpContextRxImpl context = new DnpContextRxImpl(createBuilder());
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        LakehouseClientRxImpl lakehouseClientRx = Mockito.mock(LakehouseClientRxImpl.class);
        Schema schema = Mockito.mock(Schema.class);

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        PowerMockito.mockStatic(LakehouseSchemaUtils.class);
        PowerMockito.when(LakehouseSchemaUtils.getDbNameFromSchema(schema)).thenReturn("test_db");
        Mockito.when(lakehouseClientRx.createDatabaseIfNotExist(eq(schema), eq("test_db"), Mockito.any(WriteContext.class)))
                .thenReturn(Single.just(true));

        @SuppressWarnings("unchecked")
        Single<Boolean> result = Whitebox.invokeMethod(context, "checkAndCreateLakehouseDb",
                lakehouseClientRx, schema, dnpContextRx);

        assertThat(result.blockingGet(), is(true));
        Mockito.verify(lakehouseClientRx, times(1))
                .createDatabaseIfNotExist(eq(schema), eq("test_db"), Mockito.any(WriteContext.class));
        Mockito.verify(contextLogger, times(1)).debug("created database for db :{}", "test_db");
    }

    @Test
    public void testCheckAndCreateLakehouseDbReturnsFalseWhenCreateFails() throws Exception {
        DnpContextRxImpl context = new DnpContextRxImpl(createBuilder());
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        LakehouseClientRxImpl lakehouseClientRx = Mockito.mock(LakehouseClientRxImpl.class);
        Schema schema = Mockito.mock(Schema.class);
        RuntimeException expectedException = new RuntimeException("db create failed");

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        PowerMockito.mockStatic(LakehouseSchemaUtils.class);
        PowerMockito.when(LakehouseSchemaUtils.getDbNameFromSchema(schema)).thenReturn("test_db");
        Mockito.when(lakehouseClientRx.createDatabaseIfNotExist(eq(schema), eq("test_db"), Mockito.any(WriteContext.class)))
                .thenReturn(Single.error(expectedException));

        @SuppressWarnings("unchecked")
        Single<Boolean> result = Whitebox.invokeMethod(context, "checkAndCreateLakehouseDb",
                lakehouseClientRx, schema, dnpContextRx);

        assertThat(result.blockingGet(), is(false));
        Mockito.verify(contextLogger, times(1)).error("create database failed for db" + "test_db", expectedException);
    }

    @Test
    public void testCheckAndCreateLakehouseTableSuccess() throws Exception {
        DnpContextRxImpl context = new DnpContextRxImpl(createBuilder());
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        LakehouseClientRxImpl lakehouseClientRx = Mockito.mock(LakehouseClientRxImpl.class);
        Schema schema = Mockito.mock(Schema.class);

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        PowerMockito.mockStatic(LakehouseSchemaUtils.class);
        PowerMockito.when(LakehouseSchemaUtils.getTableNameFromSchema(schema)).thenReturn("test_table");
        PowerMockito.when(LakehouseSchemaUtils.getDbNameFromSchema(schema)).thenReturn("test_db");
        Mockito.when(lakehouseClientRx.createTableIfNotExists(eq(schema), eq("test_db"), eq("test_table"),
                        Mockito.any(WriteContext.class)))
                .thenReturn(Single.just(true));

        @SuppressWarnings("unchecked")
        Single<Boolean> result = Whitebox.invokeMethod(context, "checkAndCreateLakehouseTable",
                lakehouseClientRx, schema, dnpContextRx);

        assertThat(result.blockingGet(), is(true));
        Mockito.verify(lakehouseClientRx, times(1))
                .createTableIfNotExists(eq(schema), eq("test_db"), eq("test_table"), Mockito.any(WriteContext.class));
        Mockito.verify(contextLogger, times(1)).debug("created table:{} for db :{}", "test_table", "test_db");
    }

    @Test
    public void testCheckAndCreateLakehouseTableReturnsFalseWhenCreateFails() throws Exception {
        DnpContextRxImpl context = new DnpContextRxImpl(createBuilder());
        DnpContextRx dnpContextRx = Mockito.mock(DnpContextRx.class);
        LakehouseClientRxImpl lakehouseClientRx = Mockito.mock(LakehouseClientRxImpl.class);
        Schema schema = Mockito.mock(Schema.class);
        RuntimeException expectedException = new RuntimeException("table create failed");

        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        PowerMockito.mockStatic(LakehouseSchemaUtils.class);
        PowerMockito.when(LakehouseSchemaUtils.getTableNameFromSchema(schema)).thenReturn("test_table");
        PowerMockito.when(LakehouseSchemaUtils.getDbNameFromSchema(schema)).thenReturn("test_db");
        Mockito.when(lakehouseClientRx.createTableIfNotExists(eq(schema), eq("test_db"), eq("test_table"),
                        Mockito.any(WriteContext.class)))
                .thenReturn(Single.error(expectedException));

        @SuppressWarnings("unchecked")
        Single<Boolean> result = Whitebox.invokeMethod(context, "checkAndCreateLakehouseTable",
                lakehouseClientRx, schema, dnpContextRx);

        assertThat(result.blockingGet(), is(false));
        Mockito.verify(contextLogger, times(1))
                .error("tableExists failed for tableName:" + "test_table" + "dbName" + "test_db", expectedException);
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }
}
