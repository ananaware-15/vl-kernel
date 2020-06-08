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
     * Sets up the discoverySpi for IgniteClusterManager
     *
     * @return ZookeeperDiscoverySpi with basic configuration
     */
    private static ZookeeperDiscoverySpi getDiscoverySpi() {
        String zkIP = setUpZookeeperIp();
        return new ZookeeperDiscoverySpi()
                .setClientReconnectDisabled(false)
//                .setSessionTimeout(30_0000)
                .setZkRootPath("/data")
                .setZkConnectionString(zkIP);
//                .setJoinTimeout(10_000);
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
                    .setFailureDetectionTimeout(10 * 10_000); // Setting this to 100 seconds
            /*
            If one of the nodes (client or server) leaves or fails, discovery component will notify everyone else
            about this. However, this is not happening momentarily, so there is a time gap between actual failure
            and discovery notification. If a message is sent within this gap, it will end up with exception like this.
            Having said that, there is nothing additional required from your side,
            but you can probably handle the exception.
             */
        }
        return new IgniteConfiguration()
                .setFailureDetectionTimeout(10 * 10_000) // Setting this to 100 seconds
                /*
                  If one of the nodes (client or server) leaves or fails, discovery component will notify everyone else
                  about this. However, this is not happening momentarily, so there is a time gap between actual failure
                  and discovery notification. If a message is sent within this gap, it will end up with exception like
                  this. Having said that, there is nothing additional required from your side,
                  but you can probably handle the exception.
               */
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
