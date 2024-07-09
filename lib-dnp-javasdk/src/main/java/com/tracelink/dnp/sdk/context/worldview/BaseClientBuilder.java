package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.reflect.FieldUtils;

import java.util.Set;

import static java.util.Objects.isNull;

/**
 * Abstract Client builder carrying fields needed by all client builders.
 *
 * @param <T> instance extending BaseClientBuilder
 */
public abstract class BaseClientBuilder<T extends BaseClientBuilder<T>> {
    //following fields provided by consuming client
    protected ModuleContext moduleContext;
    protected ContextLogger contextLogger;
    protected DnpHeaderData dnpHeaderData;
    protected Vertx vertx;
    protected WvAccessControls wvAccessControls;
    //following fields constructed by Wv data access layer
    protected AwsClientConfiguration awsClientConfiguration;
    protected ClientSchemaManager clientSchemaManager;
    private RedisClient redisClient;
    private SolutionClient solutionClient;
    protected Set<String> requiredFields = Sets.newHashSet(
            "moduleContext",
            "contextLogger",
            "dnpHeaderData",
            "vertx",
            "wvAccessControls",
            "awsClientConfiguration",
            "clientSchemaManager");

    public T withVertx(Vertx vertx) {
        this.vertx = vertx;
        return (T) this;
    }

    public T withSolutionClientRx(SolutionClient solutionClient) {
        this.solutionClient = solutionClient;
        return (T) this;
    }

    public T withRedisClient(RedisClient redisClient) {
        this.redisClient = redisClient;
        return (T) this;
    }

    public T withSchemaValidator(ClientSchemaManager clientSchemaManager) {
        this.clientSchemaManager = clientSchemaManager;
        return (T) this;
    }

    public T withAwsClientConfiguration(AwsClientConfiguration awsClientConfiguration) {
        this.awsClientConfiguration = awsClientConfiguration;
        return (T) this;
    }

    public T withWvAccessControls(WvAccessControls wvAccessControls) {
        this.wvAccessControls = wvAccessControls;
        return (T) this;
    }

    public T withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return (T) this;
    }

    public T withDnpHeaderData(DnpHeaderData dnpHeaderData) {
        this.dnpHeaderData = dnpHeaderData;
        return (T) this;
    }

    public T withContextLogger(ContextLogger contextLogger) {
        this.contextLogger = contextLogger;
        return (T) this;
    }

    /**
     * Returns true if all requiredFields are non-null, else false.
     *
     * @return true if the builder has non-null references for all required fields
     */
    public Boolean isReady() {
        String fname = null;
        try {
            for (String f : getRequiredFields()) {
                fname = f;
                Object object = FieldUtils.readField(this, f, true);
                if (isNull(object)) {
                    return false;
                }
            }
        } catch (IllegalAccessException e) {
            throw new RuntimeException("Unable to access field %s".format(fname));
        }
        return true;
    }

    /**
     * Returns true if all requiredFields are non-null, else false.
     *
     * @return true if the builder has non-null references for all required fields
     */
    public Boolean isReadyNoPolicyClient() {
        String fname = null;
        try {
            for (String f : getRequiredFields()) {
                fname = f;
                if (f.equals("policyClient") || f.equals("policyClientRx")) {
                    continue;
                }
                Object object = FieldUtils.readField(this, f, true);
                if (isNull(object)) {
                    return false;
                }
            }
        } catch (IllegalAccessException e) {
            throw new RuntimeException("Unable to access field %s".format(fname));
        }
        return true;
    }

    /**
     * Adds 1 or more fields to the requiredField set.
     *
     * @param fieldNames list of field names to add to the required set.
     */
    protected void addRequiredFields(Set<String> fieldNames) {
        getRequiredFields().addAll(fieldNames);
    }

    /**
     * Returns the list of the current required fields.
     *
     * @return list of field names
     */
    protected Set<String> getRequiredFields() {
        return requiredFields;
    }

    //getters
    public Vertx getVertx() {
        return vertx;
    }

    public SolutionClient getSolutionClient() {
        return solutionClient;
    }

    public RedisClient getRedisClient() {
        return redisClient;
    }

    public ClientSchemaManager getClientSchemaManager() {
        return clientSchemaManager;
    }

    public AwsClientConfiguration getAwsClientConfiguration() {
        return awsClientConfiguration;
    }

    public WvAccessControls getWvAccessControls() {
        return wvAccessControls;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public DnpHeaderData getDnpHeaderData() {
        return dnpHeaderData;
    }

    public ContextLogger getContextLogger() {
        return contextLogger;
    }
}
