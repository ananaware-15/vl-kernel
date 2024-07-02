package com.tracelink.dnp.sdk.utils;
//package com.tracelink.wv.client.util;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.admin.TLDBAdminClientRxImpl;
import com.tracelink.wv.client.api.TLDBAdminClientRx;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.client.result.DeleteResult;
import com.tracelink.wv.client.result.ReadResult;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.client.result.WriteResult;
import com.tracelink.wv.utils.common.internal.communication.CommunicationChannel;
import com.tracelink.wv.utils.common.internal.communication.CommunicationChannelFactory;
import com.tracelink.wv.utils.common.model.context.ReadContext;
import com.tracelink.wv.utils.common.model.context.WriteContext;
import com.tracelink.wv.utils.common.model.query.Clause;
import com.tracelink.wv.utils.common.model.query.Query;
import com.tracelink.wv.utils.common.model.query.QueryBuilder;
import com.tracelink.wv.utils.common.model.query.predicates.Predicate;
import com.tracelink.wv.utils.common.model.query.terms.Term;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import io.vertx.core.VertxOptions;
import io.vertx.reactivex.core.Vertx;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * A utility class to help coding unit tests.
 */
public class TLDBUtils implements QueryBuilder {

    private static final ContextLogger logger = DnpLoggerFactory.builder()
                                                                .withDataspace("TLDBUtils")
                                                                .withApplication("TLDB")
                                                                .withEventName("initTLDB")
                                                                .withLicensePlate("TLDBUtils-LP")
                                                                .createLogger(TLDBUtils.class);

    private static final String PORT = "port";
    private static final String LOCALHOST = "localhost";
    private static final String DEFAULT_TLDB_SERVER_PORT = "8080";
    private static final int DEFAULT_EVENTLOOP_SIZE = 2;


    // Prevent from misusing
    private TLDBUtils() {}

    /**
     * Start a TLDatabaseRx client with localhost and port 8080.
     * @return generated new client
     */
    public static TLDatabaseRx newTLDatabaseRx(String className, String dbName) {
        return newTLDatabaseRx(LOCALHOST, DEFAULT_TLDB_SERVER_PORT, className, dbName);
    }

    /**
     * Start a TLDatabaseRx client
     * @param host host of the server
     * @param port Netty port of the server
     * @param className name of the logger
     * @param dbName name of the LogicalDb
     * @return generated new client
     */
    public static TLDatabaseRx newTLDatabaseRx(String host, String port, String className, String dbName) {
        System.setProperty(PORT, port);

        VertxOptions vtxOptions = new VertxOptions();
        vtxOptions.setEventLoopPoolSize(DEFAULT_EVENTLOOP_SIZE);
        Vertx vertx = Vertx.vertx(vtxOptions);

        ContextLogger logger = DnpLoggerFactory.builder().createLogger(className);

        CommunicationChannelFactory factory = new CommunicationChannelFactory(vertx);
        factory.setDefaultCommunicationChannelOptions(
                new CommunicationChannel.CommunicationChannelOptions().host(host));

        TLDBAdminClientRx clientRx = new TLDBAdminClientRxImpl(factory, logger);

        return initiateDatabase(clientRx, dbName);
    }

    /**
     * Helper function to init TLDataBaseRx client
     * @param dbName
     * @return
     */
    private static TLDatabaseRx initiateDatabase(TLDBAdminClientRx clientRx, String dbName) {
        TLDatabaseRx database;
        WriteContext writeContext = new WriteContext("test");

        DbConfig dbConfig = DbConfig.builder().setDbName(dbName).build();
        database = clientRx.createDbRx(dbConfig, writeContext).doOnError(
                e -> logger.error("Error: {} when create db: {}", e, dbName)
        ).blockingGet();

        return database;
    }

    /**
     * Insert schemas to a TLDB client
     * @param databaseRx
     * @param schemasPath
     */
    public static void insertSchemas(TLDatabaseRx databaseRx, List<String> schemasPath) {
        List<String> schemas = new ArrayList<>();
        for (String path : schemasPath) {
            schemas.add(ResourceUtils.loadResource(path));
        }
        databaseRx.insertSchema(SchemaUtils.toRegistryInfoList(schemas).get(),
                new WriteContext("WriteLP")).blockingGet();
        int schemasNum = databaseRx.listSchema().blockingGet().size();
        logger.info("{} schemas inserted.", schemasNum);
    }

    public static WriteResult blockingWrite(TLDatabaseRx database, String json, WriteContext writeContext) {
        return database.insertOne(json, writeContext).blockingGet();
    }

    public static ReadResult blockingRead(TLDatabaseRx database, String key, ReadContext rc) {
        return database.getOne(key, rc)
                       .doOnSuccess(p -> System.out.println("getOne Success"))
                       .doOnError(p -> System.out.println("getOne Failed"))
                       .blockingGet();
    }

    public static ReadResult blockingScan(TLDatabaseRx database, String lastScanKey, int pageSize, ReadContext rc) {
        return database.scan(lastScanKey, pageSize, rc)
                       .blockingGet();
    }

    public static WriteResult blockingWriteMany(TLDatabaseRx database, List<String> jsons, WriteContext writeContext) {
        return database.insertMany(jsons, writeContext).blockingGet();
    }

    public static WriteResult blockingUpdate(TLDatabaseRx database, String json, WriteContext writeContext) {
        return database.saveOne(json, writeContext).blockingGet();
    }

    public static ReadResult blockingReadMany(TLDatabaseRx database, List<String> keys, ReadContext readContext) {
        return database.getMany(keys, readContext)
                       .doOnSuccess(p -> logger.info("getMany Success"))
                       .doOnError(p -> logger.info("getMany Failed"))
                       .blockingGet();
    }

    public static DeleteResult blockingDelete(TLDatabaseRx database, String key, WriteContext writeContext) {
        return database.deleteOne(key, writeContext).blockingGet();
    }

    public static WorldviewBatchWriteResult blockingDeleteMany(TLDatabaseRx database, List<String> keys, String lp) {
        return database.saveMany(new TLDBWriteBatchImpl().delete(keys, null).get(),
                                 new WriteContext(lp)).blockingGet();
    }

    public static ReadResult blockingQuery(TLDatabaseRx database, Query query, ReadContext readContext) {
        return database.query(query, readContext).blockingGet();
    }

    public static void setOrigSchemaId(Query query, String schemaId) {
        query.getPredicates().stream()
             .flatMap(TLDBUtils::getTerms)
             .forEach(
                     term -> {term.setOrigSchemaId(schemaId);}
             );
    }

    public static Stream<Term> getTerms(Predicate predicate) {
        List<Term> terms = new ArrayList<>();
        List<Clause> clauses = predicate.getClauses();
        for (Clause clause : clauses) {
            if (clause instanceof Predicate) {
                terms.addAll(getTerms((Predicate) clause).collect(Collectors.toList()));
            } else if (clause instanceof Term) {
                terms.add((Term) clause);
            }
        }
        return terms.stream();
    }

    public static WriteContext prepareWriteContext(String lp, String ownerId, Set<String> partnerNetworkNodeIds,
                                                   boolean linking, Set<String> linkingOff) {
        WriteContext writeContext = new WriteContext(lp);
        writeContext.setOwnerId(ownerId);
        writeContext.setRequesterMemberships(partnerNetworkNodeIds);
        writeContext.setLinking(linking);
        writeContext.setLinkingOff(linkingOff);
        return writeContext;
    }

    public static ReadContext prepareReadContext(String lp, String ownerId, Set<String> partnerNetworkNodeIds,
                                                 boolean linking, Set<String> linkingOff) {
        ReadContext rc = new ReadContext(lp);
        rc.setOwnerId(ownerId);
        rc.setRequesterMemberships(partnerNetworkNodeIds);
        rc.setLinking(linking);
        rc.setLinkingOff(linkingOff);
        return rc;
    }

    public static void putRandomId(ObjectNode node) {
        node.put("id", Guid.type4());
    }

    public static void putRandomOwnerId(ObjectNode node) {
        node.put("ownerId", Guid.type4());
    }

    public static void putOwnerId(ObjectNode node, String ownerId) {
        node.put("ownerId", ownerId);
    }

    public static void putPartnerNetworkNodeId(ObjectNode node, String partnerNetworkNodeId) {
        ObjectNode data = (ObjectNode) node.get("data");
        data.put("partnerNetworkNodeId", partnerNetworkNodeId);
    }

    public static void putUsername(ObjectNode node, String username) {
        ObjectNode data = (ObjectNode) node.get("data");
        data.put("username", username);
    }
}

