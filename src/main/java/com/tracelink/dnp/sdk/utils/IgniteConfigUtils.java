package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import org.apache.commons.lang3.StringUtils;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheWriteSynchronizationMode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.EventType;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.discovery.zk.ZookeeperDiscoverySpi;

import java.net.InetAddress;
import java.util.Objects;

public class IgniteConfigUtils {

    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();
    private static final boolean IS_LOCAL = new PropertiesUtils().isLocal();
    private static final ContextLogger LOGGER = createLogger();

    /**
     * Cache Configuration for Ignite CLuster Manager
     * Name - In general the Cache Name should be * so that this is defaulted to all Caches Cannot be NUll / Empty
     * CacheMode - CacheMode.PARTITIONED which is the DEFAULT caching mode.
     * backup - Set Number of backups, DEFAULT is 0
     * ReadFromBackup - Allows ICM to read from backups, DEFAULT is true
     * CacheWriteSynchronizationMode ->  FULL_SYNC indicates ignite should wait for write or commit replies from all
     * nodes, it guarantees that whenever any of the atomic or transactional writes,
     * DEFAULT is PRIMARY_SYNC
     *
     * @return CacheConfiguration to set for Ignite Configuration
     */
    private static CacheConfiguration getGeneralCacheConfiguration() {
        return new CacheConfiguration()
                .setName("*")
                .setCacheMode(CacheMode.PARTITIONED)
                .setBackups(1) // TODO Set backups to 0 and observe the effects
                .setReadFromBackup(false) // TODO if backups are 1, then set true and observe effects
                .setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_SYNC); // TODO set to FULL_SYNC, observe
    }

    /**
     * Vertx Cache Configuration for Ignite CLuster Manager
     * Name - In general the Cache Name should be * so that this is defaulted to all Caches Cannot be NUll / Empty
     * CacheMode - CacheMode.PARTITIONED which is the DEFAULT caching mode.
     * backup - Set Number of backups, DEFAULT is 0
     * ReadFromBackup - Allows ICM to read from backups, DEFAULT is true
     * CacheWriteSynchronizationMode ->  FULL_SYNC indicates ignite should wait for write or commit replies from all
     * nodes, it guarantees that whenever any of the atomic or transactional writes,
     * DEFAULT is PRIMARY_SYNC
     *
     * @return CacheConfiguration to set for Ignite Configuration
     */
    private static CacheConfiguration getVertxCacheConfiguration() {
        return new CacheConfiguration()
                .setName("__vertx.*")
                .setCacheMode(CacheMode.PARTITIONED)
                .setBackups(1) // TODO Set backups to 0 and observe the effects
                .setReadFromBackup(false) // TODO if backups are 1, then set true and observe effects
                .setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_SYNC); // TODO set to FULL_SYNC, observe
    }

    /**
     * Sets Up the defaults TCPCommunicationSpi for the Ignite Cluster Manager
     * <p>
     * SocketWriteTimeout is set to 4000, DEFAULT is 2000;
     * All the other parameters are the defaults set in TcpCommunicationSpi.class
     *
     * @return TcpCommunicationSpi to set for Ignite Configuration
     */
    private static TcpCommunicationSpi getTcpCommunicationSpi() {
        return new TcpCommunicationSpi()
                .setUsePairedConnections(true)
                .setSocketWriteTimeout(4000)
                .setLocalPort(47100)
                .setLocalPortRange(100);
    }

    /**
     * Sets up the discoverySpi for IgniteClusterManager
     *
     * @return ZookeeperDiscoverySpi with basic configuration
     */
    private static ZookeeperDiscoverySpi getDiscoverySpi() {
        String zkIP = setUpZookeeperIp();
        return new ZookeeperDiscoverySpi()
                .setClientReconnectDisabled(false)
                .setSessionTimeout(30_0000)
                .setZkRootPath("/data")
                .setZkConnectionString(zkIP)
                .setJoinTimeout(10_000);
    }

    /**
     * Sets up the ignite configuration to be used by the ignite cluster manager
     * EventType.EVT_CACHE_OBJECT_REMOVED Important one, this seemed to have done the trick for correcting the loosing
     * subscribers
     *
     * @return IgniteConfiguration to be used by thr cluster manager
     */
    private static IgniteConfiguration getIgniteConfiguration() {
        final boolean local_zk_enable = EnvironmentUtils.getValue("LOCAL_ZK_ENABLE", false);
        if (!local_zk_enable && IS_LOCAL) {
            return new IgniteConfiguration()
                    //.setCacheConfiguration(getGeneralCacheConfiguration(), getVertxCacheConfiguration())
                    .setIncludeEventTypes(EventType.EVT_CACHE_OBJECT_REMOVED)
                    .setCommunicationSpi(getTcpCommunicationSpi());
        }
        return new IgniteConfiguration()
                //.setCacheConfiguration(getGeneralCacheConfiguration(), getVertxCacheConfiguration())
                .setIncludeEventTypes(EventType.EVT_CACHE_OBJECT_REMOVED)
                .setCommunicationSpi(getTcpCommunicationSpi())
                .setDiscoverySpi(getDiscoverySpi());

    }

    /**
     * Utility function for doing a dns lookup and retrieving the clusterIp
     * else return local docker ip
     *
     * @return zk CLusterIP
     */
    private static String setUpZookeeperIp() {
        if (IS_LOCAL) {
            return EnvironmentUtils.getValue("ZOOKEEPER_IP", "127.0.0.1:2181");
        } else {
            String zkDns = StringUtils.join("zk-cs.", ENVIRONMENT, ".svc.cluster.local");
            return Try.of(() -> InetAddress.getByName(zkDns))
                    .filter(Objects::nonNull)
                    .map(InetAddress::getHostAddress)
                    .onSuccess(add -> LOGGER.info("ZK host address: {}", add))
                    .onFailure(ex -> LOGGER.error("Error while getting zk host address", ex))
                    .getOrElseGet(ex -> "127.0.0.1:2181");
        }
    }

    private static ContextLogger createLogger() {
        return Utils.createLogger(null, "", "tlLauncher", "",
                IgniteConfigUtils.class, null, null);
    }

    /**
     * Function for getting the cluster Manager
     *
     * @return new IgniteCluster Manager instance
     */
    public static IgniteClusterManager getIgniteClusterManager() {
        return new IgniteClusterManager(getIgniteConfiguration());
    }

}
