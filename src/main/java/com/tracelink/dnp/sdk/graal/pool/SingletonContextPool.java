package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class SingletonContextPool extends ContextPoolBase implements GraalContextPool {

    private final GraalEngine engine;
    private final Map<String, String> contextOptions;
    private final Map<String, Object> configMap;
    private final Object lock = new Object();
    private final String deployedAt;
    private Try<GraalContext> context = null;

    /**
     * Construct a GraalContextPool that creates a single Context that is never closed.
     * (Technically not a pool.)
     *
     * @param name       - Pool name
     * @param engine     - Graal engine used to create context
     * @param configMap  - Configuration
     * @param deployedAt - Location of the module's deployment
     * @param logger     - Context logger
     */
    public SingletonContextPool(String name,
                                GraalEngine engine,
                                Map<String, Object> configMap,
                                String deployedAt,
                                ContextLogger logger) {
        super(logger);

        this.engine = engine;
        this.contextOptions = getAndNormalizeContextOptions(configMap, name);
        this.deployedAt = deployedAt;

        this.configMap = Map.of(
                "type", GraalContextPoolBuilder.PoolType.SINGLETON,
                "name", name,
                "contextOptions", contextOptions
        );
    }

    Map<String, String> getAndNormalizeContextOptions(Map<String, Object> configMap, String sourceName) {
        //if the inspect option is present then enable the debugger
        Map<String, String> contextOptions = getJsContextOptions(configMap);
        String debuggingSource = contextOptions.get("debuggingSource");
        //The passed in options will be set to the engine.
        //Removing the debuggingSource since it is not an engine option.
        contextOptions.remove("debuggingSource");

        //if the debuggingSource does not match the source name then remove the debugging options
        //Note: The debugging options should be kept only for one pool where the sourceName matches the debuggingSource.
        if (StringUtils.isNotEmpty(sourceName)
                && !StringUtils.equals(sourceName, debuggingSource)) {
            return Maps.filterEntries(contextOptions, entry -> Objects.nonNull(entry)
                    && !StringUtils.contains(entry.getKey(), "debuggingSource")
                    && !StringUtils.startsWith(entry.getKey(), "inspect.")
                    && !StringUtils.contains(entry.getKey(), "inspect"));
        } else {
            //if the user sets the debuggingSource but forgets to set the inspect option then
            //this logic will auto add the default inspect option.
            contextOptions.putIfAbsent("inspect", "");
        }

        if (contextOptions.containsKey("inspect")) {
            String inspectValue = contextOptions.get("inspect");
            String hostAndPort = "localhost:9229";//this is the default value
            if (StringUtils.isNotEmpty(inspectValue)) {
                String host = "localhost";
                String port;
                if (inspectValue.contains(":")) {
                    host = StringUtils.defaultIfEmpty(StringUtils.substringBefore(inspectValue, ":"),
                            "localhost").trim();
                    port = StringUtils.defaultIfEmpty(StringUtils.substringAfter(inspectValue, ":"),
                            "9229").trim();
                } else {
                    //if only the port is specified
                    //jsOptions.getInteger("inspect")
                    port = Try.of(() -> Integer.valueOf(inspectValue))
                            .onFailure(error ->
                                    logger.error("Bad configuration value for inspect option {}. "
                                                    + "The correct format for it is [host:port] or just [port]",
                                            inspectValue))
                            .orElse(9229).toString();
                }
                hostAndPort = host + ":" + port;
            }
            String path = contextOptions.getOrDefault("inspect.Path", uuid());
            String url = String.format("devtools://devtools/bundled/js_app.html?ws=%s/%s", hostAndPort, path);
            logger.info("Started JS debugging session on {}. Please open the following URL in Chrome {}",
                    hostAndPort,
                    url);
            contextOptions.put("inspect", hostAndPort);
        }
        return contextOptions;
    }

    /**
     * Borrow a context from the pool.
     *
     * @return Pooled context
     */
    @Override
    public Try<GraalContext> borrowContext() {
        if (context == null) {
            synchronized (lock) {
                if (context == null) {
                    context = Try.of(() -> engine.newContext(contextOptions, deployedAt));
                }
            }
        }
        return context;
    }

    /**
     * Return a context to the pool.
     *
     * @param context - Context which was retrieved using {@code borrowContext}
     * @return Void on success, Exception on error
     */
    @Override
    public Try<Void> returnContext(GraalContext context) {
        return Try.success(null);
    }

    /**
     * Get a snapshot of the current pool stats.
     *
     * @return Pool stats
     */
    @Override
    public Map<String, Object> getStats() {
        return Map.of(
                "numActive", 1,
                "numIdle", 0,
                "maxTotal", 1
        );
    }

    /**
     * Get a copy of the configuration used to create the pool.
     *
     * @return Pool configuration
     */
    @Override
    public Map<String, Object> getConfig() {
        return configMap;
    }
}
