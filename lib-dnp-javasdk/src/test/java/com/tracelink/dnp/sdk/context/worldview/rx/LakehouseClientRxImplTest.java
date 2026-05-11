package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.api.context.worldview.lakehouse.BulkItemResponse;
import com.tracelink.dnp.api.context.worldview.lakehouse.BulkResponse;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Clause;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.Predicate;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.utils.common.lakehouse.LakehouseUtils;
import com.tracelink.wv.utils.common.lakehouse.util.LakehouseSchemaUtils;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.schema.SchemaType;
import com.tracelink.wv.utils.common.schema.ServerSchemaManager;
import com.tracelink.wv.utils.model.lakehouse.LakehouseDefinition;
import com.tracelink.wv.utils.model.lakehouse.LakehouseField;
import com.tracelink.wv.utils.model.lakehouse.LakehouseModelMeta;
import com.tracelink.wv.utils.model.lakehouse.LakehouseModelMetaHelper;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.mysqlclient.MySQLPool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.RowIterator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import static com.tracelink.wv.utils.common.util.schema.SchemaUtils.toRegistryInfoList;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.mock;

@RunWith(PowerMockRunner.class)
@PrepareForTest({LakehouseUtils.class, DnpContextRx.class, LakehouseModelMetaHelper.class, LakehouseSchemaUtils.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*",
        "javax.security.*", "javax.security.auth.*", "sun.security.*"})
public class LakehouseClientRxImplTest {
    @Mock
    private DnpContextRx dnpContextRx;

    @Mock
    private ContextLogger contextLogger;

    private LakehouseClientRxImpl client;

    @Before
    public void setUp() {
        PowerMockito.mockStatic(LakehouseUtils.class);

        when(dnpContextRx.log()).thenReturn(contextLogger);

        // ---- info(String, Object...)
        doNothing().when(contextLogger)
                .info(anyString(), ArgumentMatchers.<Object[]>any());

        // ---- info(String, Throwable)
        doNothing().when(contextLogger)
                .info(anyString(), any(Throwable.class));

        // ---- error(String, Object...)
        doNothing().when(contextLogger)
                .error(anyString(), ArgumentMatchers.<Object[]>any());

        // ---- error(String, Throwable)
        doNothing().when(contextLogger)
                .error(anyString(), any(Throwable.class));

        // ---- debug(String, Object...)
        doNothing().when(contextLogger)
                .debug(anyString(), ArgumentMatchers.<Object[]>any());

        // ---- debug(String, Throwable)
        doNothing().when(contextLogger)
                .debug(anyString(), any(Throwable.class));

        client = new LakehouseClientRxImpl(mock(MySQLPool.class), dnpContextRx);
    }

    @Test
    public void testCreateDatabaseIfNotExistSuccess() {
        Schema schema = mock(Schema.class);
        RowSet<Row> mockRowSet = mock(RowSet.class);
        WriteContext writeContext = mock(WriteContext.class);

        PowerMockito.mockStatic(LakehouseSchemaUtils.class);
        when(schema.getSchemaId()).thenReturn("schema-1");
        when(LakehouseSchemaUtils.getDDLForDb("test_db")).thenReturn("CREATE DATABASE IF NOT EXISTS test_db");
        when(LakehouseUtils.executeDirect("CREATE DATABASE IF NOT EXISTS test_db", true))
                .thenReturn(Single.just(mockRowSet));
        when(mockRowSet.rowCount()).thenReturn(1);

        Boolean result = client.createDatabaseIfNotExist(schema, "test_db", writeContext).blockingGet();

        assertTrue(result);
    }

    @Test
    public void testCreateDatabaseIfNotExistFailure() {
        Schema schema = mock(Schema.class);
        WriteContext writeContext = mock(WriteContext.class);
        RuntimeException expectedException = new RuntimeException("db create failed");

        PowerMockito.mockStatic(LakehouseSchemaUtils.class);
        when(schema.getSchemaId()).thenReturn("schema-1");
        when(LakehouseSchemaUtils.getDDLForDb("test_db")).thenReturn("CREATE DATABASE IF NOT EXISTS test_db");
        when(LakehouseUtils.executeDirect("CREATE DATABASE IF NOT EXISTS test_db", true))
                .thenReturn(Single.error(expectedException));

        try {
            client.createDatabaseIfNotExist(schema, "test_db", writeContext).blockingGet();
            fail("Expected exception");
        } catch (RuntimeException ex) {
            assertEquals(expectedException, ex);
        }
    }

    @Test
    public void testCreateTableIfNotExistsSuccess() throws Exception {
        Schema schema = loadSimpleLakehouseSchema();
        WriteContext writeContext = mock(WriteContext.class);
        LakehouseModelMeta currentModelMeta = new LakehouseModelMeta(schema);

        PowerMockito.mockStatic(LakehouseModelMetaHelper.class);
        when(LakehouseModelMetaHelper.getModel(currentModelMeta.getModelName(), contextLogger))
                .thenReturn(Maybe.just(currentModelMeta));

        Boolean result = client.createTableIfNotExists(schema, "test_db", "test_table", writeContext).blockingGet();

        assertTrue(result);
    }

    @Test
    public void testCreateTableIfNotExistsFailure() throws Exception {
        Schema schema = loadSimpleLakehouseSchema();
        LakehouseModelMeta lakehouseModelMeta = new LakehouseModelMeta(schema);
        LakehouseModelMeta priorModelMeta = mock(LakehouseModelMeta.class);
        SynchronizationClientRx synchronizationClientRx = mock(SynchronizationClientRx.class);
        LockClientRx lockClientRx = mock(LockClientRx.class);
        RowSet<Row> mockRowSet = mock(RowSet.class);
        WriteContext writeContext = mock(WriteContext.class);
        RuntimeException expectedException = new RuntimeException("table create failed");

        PowerMockito.mockStatic(LakehouseModelMetaHelper.class);
        when(LakehouseModelMetaHelper.getModel(lakehouseModelMeta.getModelName(), contextLogger))
                .thenReturn(Maybe.just(priorModelMeta));
        when(dnpContextRx.synchronization()).thenReturn(synchronizationClientRx);
        when(synchronizationClientRx.lock(anyString())).thenReturn(lockClientRx);
        when(lockClientRx.tryAcquire(anyLong(), anyLong(), any())).thenReturn(Single.just(lockClientRx));
        when(LakehouseModelMetaHelper.applyDdl(lakehouseModelMeta, priorModelMeta, List.of(), contextLogger))
                .thenReturn(Single.error(expectedException));

        try {
            client.createTableIfNotExists(schema, "test_db", "test_table", writeContext).blockingGet();
            fail("Expected exception");
        } catch (RuntimeException ex) {
            assertEquals(expectedException, ex);
        }
    }

    private Schema loadSimpleLakehouseSchema() throws Exception {
        ServerSchemaManager serverSchemaManager = new ServerSchemaManager(SchemaType.LAKEHOUSE);
        List<String> schemas = new ArrayList<>();
        schemas.add(ResourceUtils.loadResource("/schemas/lakehouse/simpleLakehouseTestSchema.json"));
        serverSchemaManager.loadSchema(toRegistryInfoList(schemas).get());
        return serverSchemaManager.getSchema("test-unit:simpleLakehouseTestSchema");
    }

    @Test
    public void TestCreateRecordsSuccess() {
        RowSet<Row> mockRowSet = mock(RowSet.class);
        when(LakehouseUtils.executeDirect(anyString(), anyBoolean())).thenReturn(Single.just(mockRowSet));
        when(mockRowSet.rowCount()).thenReturn(2);

        WriteContext writeContext = mock(WriteContext.class);

        List<String> payload = List.of(
                new JsonObject()
                        .put("table", "test_table")
                        .put("database", "test_db")
                        .put("id", "1")
                        .put("record", new JsonArray()
                                .add(new JsonObject().put("name", "a")))
                        .encode(),
                new JsonObject()
                        .put("table", "test_table")
                        .put("database", "test_db")
                        .put("id", "2")
                        .put("record", new JsonArray()
                                .add(new JsonObject().put("name", "b")))
                        .encode()
        );

        BulkResponse response = client.createRecords(payload, writeContext)
                .blockingGet();

        assertEquals(2, response.getTotalItems());
        assertEquals(2, response.getSuccessfulItems());
        assertEquals(0, response.getFailedItems());
        assertFalse(response.hasFailures());
        assertEquals(2, response.getItems().size());

        for (BulkItemResponse item : response.getItems()) {
            assertEquals("create", item.getOperation());
            assertEquals(2, item.getAffectedRows());
            assertTrue(item.isSuccessful());
        }
    }

    @Test
    public void TestCreateRecordsFailure() {
        RowSet<Row> mockRowSet = mock(RowSet.class);
        when(LakehouseUtils.executeDirect(anyString(), anyBoolean())).thenReturn(Single.just(mockRowSet));
        when(mockRowSet.rowCount()).thenReturn(2);

        WriteContext writeContext = mock(WriteContext.class);

        List<String> payload = List.of(
                new JsonObject()
                        .put("table", "test_table")
                        .put("id", "1")
                        .put("record", new JsonArray()
                                .add(new JsonObject().put("name", "a")))
                        .encode(),
                new JsonObject()
                        .put("table", "test_table")
                        .put("id", "2")
                        .put("record", new JsonArray()
                                .add(new JsonObject().put("name", "b")))
                        .encode()
        );

        BulkResponse response = client.createRecords(payload, writeContext)
                .blockingGet();

        assertEquals(2, response.getTotalItems());
        assertEquals(2, response.getFailedItems());
        assertTrue(response.hasFailures());
    }

    @Test
    public void TestUpdateRecordsSuccess() {
        RowSet<Row> mockRowSet = mock(RowSet.class);
        when(LakehouseUtils.executeDirect(anyString(), anyBoolean())).thenReturn(Single.just(mockRowSet));
        when(mockRowSet.rowCount()).thenReturn(2);

        WriteContext writeContext = mock(WriteContext.class);

        List<String> payload = List.of(
                new JsonObject()
                        .put("table", "test_table")
                        .put("database", "test_db")
                        .put("id", "1")
                        .put("updates", (new JsonObject().put("name", "aa")))
                        .put("where", (new JsonObject().put("id", 1)))
                        .encode(),
                new JsonObject()
                        .put("table", "test_table")
                        .put("database", "test_db")
                        .put("id", "2")
                        .put("updates", (new JsonObject().put("name", "bb")))
                        .put("where", (new JsonObject().put("id", 2)))
                        .encode()
        );

        BulkResponse response = client.updateRecords(payload, writeContext)
                .blockingGet();

        assertEquals(2, response.getTotalItems());
        assertEquals(2, response.getSuccessfulItems());
        assertEquals(0, response.getFailedItems());
        assertFalse(response.hasFailures());
        assertEquals(2, response.getItems().size());

        for (BulkItemResponse item : response.getItems()) {
            assertEquals("update", item.getOperation());
            assertEquals(2, item.getAffectedRows());
            assertTrue(item.isSuccessful());
        }
    }

    @Test
    public void TestUpdateRecordsFailure() {
        RowSet<Row> mockRowSet = mock(RowSet.class);
        when(LakehouseUtils.executeDirect(anyString(), anyBoolean())).thenReturn(Single.just(mockRowSet));
        when(mockRowSet.rowCount()).thenReturn(2);

        WriteContext writeContext = mock(WriteContext.class);

        List<String> payload = List.of(
                new JsonObject()
                        .put("table", "test_table")
                        .put("id", "1")
                        .put("updates", (new JsonObject().put("name", "aa")))
                        .put("where", (new JsonObject().put("id", 1)))
                        .encode(),
                new JsonObject()
                        .put("table", "test_table")
                        .put("id", "2")
                        .put("updates", (new JsonObject().put("name", "bb")))
                        .put("where", (new JsonObject().put("id", 2)))
                        .encode()
        );

        BulkResponse response = client.updateRecords(payload, writeContext)
                .blockingGet();

        assertEquals(2, response.getTotalItems());
        assertEquals(2, response.getFailedItems());
        assertTrue(response.hasFailures());
    }

    @Test
    public void TestDeleteRecordsSuccess() {
        RowSet<Row> mockRowSet = mock(RowSet.class);
        when(LakehouseUtils.executeDirect(anyString(), anyBoolean())).thenReturn(Single.just(mockRowSet));
        when(mockRowSet.rowCount()).thenReturn(0);

        WriteContext writeContext = mock(WriteContext.class);

        List<String> payload = List.of(
                new JsonObject()
                        .put("table", "test_table")
                        .put("database", "test_db")
                        .put("id", "1")
                        .put("where", (new JsonObject().put("id", 1)))
                        .encode(),
                new JsonObject()
                        .put("table", "test_table")
                        .put("database", "test_db")
                        .put("id", "2")
                        .put("where", (new JsonObject().put("id", 2)))
                        .encode()
        );

        BulkResponse response = client.deleteRecords(payload, writeContext)
                .blockingGet();

        assertEquals(2, response.getTotalItems());
        assertEquals(0, response.getFailedItems());
        assertFalse(response.hasFailures());
        assertEquals(2, response.getItems().size());

        for (BulkItemResponse item : response.getItems()) {
            assertEquals("delete", item.getOperation());
            assertTrue(item.isSuccessful());
        }
    }

    @Test
    public void TestDeleteRecordsFailure() {
        RowSet<Row> mockRowSet = mock(RowSet.class);
        when(LakehouseUtils.executeDirect(anyString(), anyBoolean())).thenReturn(Single.just(mockRowSet));
        when(mockRowSet.rowCount()).thenReturn(0);

        WriteContext writeContext = mock(WriteContext.class);

        List<String> payload = List.of(
                new JsonObject()
                        .put("table", "test_table")
                        .put("id", "1")
                        .put("where", (new JsonObject().put("id", 1)))
                        .encode(),
                new JsonObject()
                        .put("table", "test_table")
                        .put("id", "2")
                        .put("where", (new JsonObject().put("id", 2)))
                        .encode()
        );

        BulkResponse response = client.deleteRecords(payload, writeContext)
                .blockingGet();

        assertEquals(2, response.getTotalItems());
        assertEquals(2, response.getFailedItems());
        assertTrue(response.hasFailures());
    }

    @Test
    public void TestDropTableSuccess() {
        List<String> executedSql = new ArrayList<>();
        RowSet<Row> dropRowSet = mock(RowSet.class);
        RowSet<Row> selectRowSet = mock(RowSet.class);
        RowSet<Row> deleteRowSet = mock(RowSet.class);
        RowIterator<Row> iterator = mock(RowIterator.class);
        Row row = mock(Row.class);

        when(dropRowSet.rowCount()).thenReturn(0);
        doReturn(iterator).when(selectRowSet).iterator();
        when(iterator.hasNext()).thenReturn(true, false);
        when(iterator.next()).thenReturn(row);
        when(row.getString("model_name")).thenReturn("test-unit:test_table");
        when(deleteRowSet.rowCount()).thenReturn(1);

        when(LakehouseUtils.executeDirect(anyString(), anyBoolean()))
                .thenAnswer(invocation -> {
                    String sql = invocation.getArgument(0);
                    executedSql.add(sql);
                    int step = executedSql.size();
                    if (step == 1) {
                        return Single.just(dropRowSet);
                    }
                    if (step == 2) {
                        return Single.just(selectRowSet);
                    }
                    return Single.just(deleteRowSet);
                });

        WriteContext writeContext = mock(WriteContext.class);
        String payload = new JsonObject()
                .put("database", "test_db")
                .put("tableName", "Test_table_test")
                .put("id", "drop-1")
                .encode();

        BulkResponse response = client.dropTable(payload, writeContext).blockingGet();

        assertEquals(1, response.getTotalItems());
        assertEquals(1, response.getSuccessfulItems());
        assertEquals(0, response.getFailedItems());
        assertFalse(response.hasFailures());
        assertEquals("drop-table", response.getItems().get(0).getOperation());
        assertEquals("drop-1", response.getItems().get(0).getId());
        assertEquals(3, executedSql.size());
        assertTrue(executedSql.get(0).contains("DROP TABLE `test_db`.`Test_table_test`"));
        assertTrue(executedSql.get(1).contains("SELECT model_name FROM lakehouse_meta.model_meta"));
        assertTrue(executedSql.get(2).contains("DELETE FROM lakehouse_meta.model_meta"));
    }

    @Test
    public void TestDropTableFailureWhenTableIsMissing() {
        List<String> executedSql = new ArrayList<>();
        when(LakehouseUtils.executeDirect(anyString(), anyBoolean()))
                .thenAnswer(invocation -> {
                    executedSql.add(invocation.getArgument(0));
                    return Single.error(new RuntimeException("Unknown table 'test_db.test_table_Test'"));
                });

        WriteContext writeContext = mock(WriteContext.class);
        String payload = new JsonObject()
                .put("database", "test_db")
                .put("tableName", "Test_table_test")
                .put("id", "drop-404")
                .encode();

        BulkResponse response = client.dropTable(payload, writeContext).blockingGet();

        assertEquals(1, response.getTotalItems());
        assertEquals(1, response.getFailedItems());
        assertTrue(response.hasFailures());
        assertEquals("drop-table", response.getItems().get(0).getOperation());
        assertEquals("drop-404", response.getItems().get(0).getId());
        assertTrue(response.getItems().get(0).getFailureMessage().contains("does not exist"));
        assertEquals(1, executedSql.size());
        assertTrue(executedSql.get(0).contains("DROP TABLE `test_db`.`Test_table_test`"));
    }

    @Test
    public void TestDropTableFailureForMalformedPayload() {
        WriteContext writeContext = mock(WriteContext.class);
        String payload = "";

        BulkResponse response = client.dropTable(payload, writeContext).blockingGet();

        assertEquals(1, response.getTotalItems());
        assertEquals(1, response.getFailedItems());
        assertTrue(response.hasFailures());
        assertEquals("drop-table", response.getItems().get(0).getOperation());
    }

    @Test
    public void TestGetRecordsSuccess() {
        Row row1 = mock(Row.class);
        Row row2 = mock(Row.class);

        RowIterator<Row> iterator = mock(RowIterator.class);
        when(iterator.hasNext()).thenReturn(true, true, false);
        when(iterator.next()).thenReturn(row1, row2);

        RowSet<Row> rowSet = mock(RowSet.class);
        doReturn(iterator).when(rowSet).iterator();
        when(rowSet.rowCount()).thenReturn(2);

        when(LakehouseUtils.executeDirect(anyString(), anyBoolean())).thenReturn(Single.just(rowSet));

        ReadContext readContext = mock(ReadContext.class);

        List<String> payload = List.of(
                new JsonObject()
                        .put("table", "test_table")
                        .put("database", "test_db")
                        .put("id", "1")
                        .put("where", (new JsonObject().put("id", 1)))
                        .encode(),
                new JsonObject()
                        .put("table", "test_table")
                        .put("database", "test_db")
                        .put("id", "2")
                        .put("where", (new JsonObject().put("id", 2)))
                        .encode()
        );

        BulkResponse response = client.getRecords(payload, readContext)
                .blockingGet();

        assertEquals(2, response.getTotalItems());
        assertEquals(0, response.getFailedItems());
        assertFalse(response.hasFailures());
        assertEquals(2, response.getItems().size());

        for (BulkItemResponse item : response.getItems()) {
            assertEquals("get", item.getOperation());
            assertTrue(item.isSuccessful());
        }
    }

    @Test
    public void TestGetRecordsFailure() {
        Row row1 = mock(Row.class);
        Row row2 = mock(Row.class);

        RowIterator<Row> iterator = mock(RowIterator.class);
        when(iterator.hasNext()).thenReturn(true, true, false);
        when(iterator.next()).thenReturn(row1, row2);

        RowSet<Row> rowSet = mock(RowSet.class);
        doReturn(iterator).when(rowSet).iterator();
        when(rowSet.rowCount()).thenReturn(1);

        when(LakehouseUtils.executeDirect(anyString(), anyBoolean())).thenReturn(Single.just(rowSet));

        ReadContext readContext = mock(ReadContext.class);

        List<String> payload = List.of(
                new JsonObject()
                        .put("table", "test_table")
                        .put("id", "1")
                        .put("where", (new JsonObject().put("id", 1)))
                        .encode()
        );

        BulkResponse response = client.getRecords(payload, readContext)
                .blockingGet();

        assertEquals(1, response.getTotalItems());
        assertEquals(1, response.getFailedItems());
        assertTrue(response.hasFailures());
    }

    @Test
    public void testQueryRecordsSuccess() throws Exception {
        PowerMockito.mockStatic(LakehouseSchemaUtils.class);

        Query query = mockLuceneQuery(
                "demo-motd:tlqeObservabilityCounter",
                "data.agentId:Prasad"
        );

        LakehouseModelMeta metadata = mock(LakehouseModelMeta.class);
        LakehouseDefinition definition = mock(LakehouseDefinition.class);
        LakehouseField agentIdField = mock(LakehouseField.class);
        when(metadata.getDbName()).thenReturn("sample_db_name");
        when(metadata.getTableName()).thenReturn("tlqeobservabilitycounter");
        when(metadata.getLakehouseDefinition()).thenReturn(definition);
        when(definition.getFields()).thenReturn(List.of(agentIdField));

        when(agentIdField.getFieldName()).thenReturn("data.agentId");
        when(agentIdField.getModelDataType()).thenReturn("string");
        when(agentIdField.getLakehouseDataType()).thenReturn("string");
        when(agentIdField.getColumnName()).thenReturn("agentid");
        when(agentIdField.getSubFields()).thenReturn(Collections.emptyList());
        when(agentIdField.getArrayElementField()).thenReturn(null);

        when(LakehouseSchemaUtils.getObjectTypeMetadata(anyString(), any())).thenReturn(Maybe.just(metadata));

        Row row = mock(Row.class);
        when(row.size()).thenReturn(1);
        when(row.getValue(0)).thenReturn("Prasad");
        when(row.getColumnName(0)).thenReturn("agentid");

        RowIterator<Row> iterator = mock(RowIterator.class);
        when(iterator.hasNext()).thenReturn(true, false);
        when(iterator.next()).thenReturn(row);

        RowSet<Row> rowSet = mock(RowSet.class);
        doReturn(iterator).when(rowSet).iterator();
        when(rowSet.rowCount()).thenReturn(1);

        AtomicReference<String> executedSql = new AtomicReference<>();
        when(LakehouseUtils.executeDirect(anyString(), anyBoolean())).thenAnswer(invocation -> {
            executedSql.set(invocation.getArgument(0));
            return Single.just(rowSet);
        });

        ReadContext readContext = mock(ReadContext.class);

        BulkResponse response = client.queryRecords(query, readContext).blockingGet();

        assertEquals(1, response.getTotalItems());
        assertEquals(0, response.getFailedItems());
        assertFalse(response.hasFailures());
        assertEquals(1, response.getItems().size());
        assertEquals("query", response.getItems().get(0).getOperation());
        assertTrue(response.getItems().get(0).isSuccessful());

        assertEquals(
                "SELECT * FROM (SELECT agentid AS `data.agentId` FROM sample_db_name.tlqeobservabilitycounter) lakehouse_view WHERE `data.agentId` = 'Prasad'",
                executedSql.get()
        );
    }

    @Test
    public void testQueryRecordsSubtypeNotImplementedFailure() throws Exception {
        PowerMockito.mockStatic(LakehouseSchemaUtils.class);

        Query query = mockLuceneQuery(
                "demo-motd:tlqeObservabilityCounter",
                "data.agentId:Prasad and indexLuceneSubType:observabilityTokensByDay"
        );

        LakehouseModelMeta metadata = mock(LakehouseModelMeta.class);
        when(LakehouseSchemaUtils.getObjectTypeMetadata(anyString(), any())).thenReturn(Maybe.just(metadata));

        ReadContext readContext = mock(ReadContext.class);

        BulkResponse response = client.queryRecords(query, readContext).blockingGet();

        assertEquals(1, response.getTotalItems());
        assertEquals(1, response.getFailedItems());
        assertTrue(response.hasFailures());
        assertEquals("query", response.getItems().get(0).getOperation());
        assertTrue(response.getItems().get(0).getFailureMessage().contains("not implemented"));
    }

    @SuppressWarnings("unchecked")
    private Query mockLuceneQuery(String schemaId, String luceneFilter) {
        Query query = mock(Query.class);
        Predicate predicate = mock(Predicate.class);
        Term term = mock(Term.class);
        Term.FtsInfo ftsInfo = mock(Term.FtsInfo.class);

        when(query.getPredicates()).thenReturn(List.of(predicate));
        when(query.getIncludeFields()).thenReturn(new String[0]);

        when(predicate.getClauses()).thenReturn(List.of((Clause) term));

        when(term.getComparisonOperator()).thenReturn(ComparisonOperator.LUCENE_FTS);
        when(term.getSchemaId()).thenReturn(schemaId);
        when(term.getFtsInfo()).thenReturn(ftsInfo);

        when(ftsInfo.getValue()).thenReturn(luceneFilter);
        when(ftsInfo.getSortFieldMap()).thenReturn(null);

        return query;
    }
}
