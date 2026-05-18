package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.worldview.rx.LakehouseClientRxImpl;
import com.tracelink.wv.utils.common.lakehouse.LakehouseMySQLClient;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLPool;
import io.vertx.reactivex.core.Vertx;
import io.vertx.sqlclient.PoolOptions;

import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getLakeHousePoolSize;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getLakehouseMaxWaitQueueSize;

/**
 * Factory to build a LakehouseClientRx using only the MySQL JDBC driver.
 */
public class LakehouseClientRxFactory {

    private final ContextLogger logger;
    private final String host;
    private final int port;
    private final String username;
    private final String password;
    private final String database;
    private final DnpContextRx context;
    private static volatile MySQLPool SHARED_POOL;

    public LakehouseClientRxFactory(ContextLogger logger,
                                    DnpContextRx context) {
        this.logger = logger;
        this.context = context;
        this.host = "localhost";
        this.port = 9030;
        this.username = "root";
        this.password = "password";
        this.database = "default_db";

    }

    public LakehouseClientRxImpl createClient(Vertx vertx,
                                              String host,
                                              int port,
                                              String user,
                                              String password) {
        // TODO - Make Connection properties configurable

        MySQLConnectOptions connectOptions = new MySQLConnectOptions()
                .setHost(host)
                .setPort(port)
                .setUser(user)
                .setPassword(password)
                .setCharset("utf8mb4")
                .setConnectTimeout(10_000);

        PoolOptions poolOptions = new PoolOptions()
                .setMaxSize(getLakeHousePoolSize())
                .setMaxWaitQueueSize(getLakehouseMaxWaitQueueSize());
        MySQLPool pool = LakehouseMySQLClient.initializeMySqlPool(vertx, connectOptions, poolOptions);
        return new LakehouseClientRxImpl(pool, this.context);
    }

    public LakehouseClientRxImpl createAdminClient(Vertx vertx,
                                              String host,
                                              int port,
                                              String user,
                                              String password) {

        MySQLConnectOptions connectOptions = new MySQLConnectOptions()
                .setHost(host)
                .setPort(port)
                .setUser(user)
                .setPassword(password)
                .setCharset("utf8mb4")
                .setConnectTimeout(10_000);

        PoolOptions poolOptions = new PoolOptions()
                .setMaxSize(2)
                .setMaxWaitQueueSize(100);
        MySQLPool pool = LakehouseMySQLClient.initializeMySqlAdminPool(vertx, connectOptions, poolOptions);
        return new LakehouseClientRxImpl(pool, this.context);
    }
}