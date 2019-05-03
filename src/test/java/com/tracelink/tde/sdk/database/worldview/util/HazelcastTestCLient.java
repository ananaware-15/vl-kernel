package com.tracelink.tde.sdk.database.worldview.util;

import com.tracelink.tde.api.functional.Try;
import com.tracelink.wv.client.context.WvRuntimeContext;
import com.tracelink.wv.client.exception.WvDbException;
import com.tracelink.wv.client.impl.HazelcastUtils;
import com.tracelink.wv.client.impl.WorldviewDatabaseHazelcast;
import io.vertx.reactivex.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

import static com.tracelink.wv.client.exception.WvDbException.Code.DB_NOT_EXIST;

public class HazelcastTestCLient {

    protected final Logger logger = LoggerFactory.getLogger(com.tracelink.wv.client.impl.WorldviewClientHazelcast.class);

    private HazelcastUtils hazelcastUtils;

    private WvRuntimeContext wvRuntimeContext;

    public Try<WorldviewDatabaseHazelcast> createDb(String dbName) {
        logger.debug("Creating Database {}.", dbName);

        return hazelcastUtils.getOrCreateIfNonExistLogicalDB(dbName)
                .map(iMap -> new WorldviewDatabaseHazelcast(dbName, hazelcastUtils));
    }

    public Try<WorldviewDatabaseHazelcast> getDb(String dbName) {
        logger.debug("Retrieving Database {}.", dbName);

        return hazelcastUtils.dbAlreadyExist(dbName)
                .flatMap(x -> checkDatabaseExists(x, dbName))
                .flatMap( result -> Try.success(new WorldviewDatabaseHazelcast(dbName, hazelcastUtils)));
    }

    public Try<Void> deleteDb(String dbName) {
        logger.debug("Deleting Database {}.", dbName);

        return hazelcastUtils.dbAlreadyExist(dbName)
                .flatMap(x -> checkDatabaseExists(x, dbName))
                .flatMap(x -> hazelcastUtils.deleteLogicalDB(dbName));
    }

    public Try<List<String>> listDb() {
        logger.debug("Listing Databases.");
        return hazelcastUtils.filterMapName();
    }

    public HazelcastTestCLient(Vertx vertx){
        this.wvRuntimeContext = new WvRuntimeContext();
        this.wvRuntimeContext.setVertx(vertx);
        this.hazelcastUtils = new HazelcastUtils(wvRuntimeContext.getVertx());
    }

    public void setHazelcastUtils(HazelcastUtils hazelcastUtils) {
        this.hazelcastUtils = hazelcastUtils;
    }

    private Try<Void> checkDatabaseExists(Boolean exist, String dbName) {
        if (!exist) {
            logger.error("Database {} does not exist.", dbName);
            return Try.failure(new WvDbException(DB_NOT_EXIST, "Database does not exist."));
        }
        return Try.success(null);
    }
}
