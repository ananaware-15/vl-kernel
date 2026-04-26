package com.tracelink.dnp.sdk.context.worldview.utils;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.wv.utils.common.lakehouse.LakehouseMySQLClient;
import io.reactivex.Single;
import io.vertx.sqlclient.DatabaseException;

import java.sql.SQLException;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

public class LakehouseCredentialsHelper {

    public static final String LH_SECRET_SUBPATH = "starrocks";
    public static final String LH_ADMIN_USER = "sr_admin_user";
    public static final String LH_DML_USER = "sr_dml_user";
    public static final String LH_READ_ONLY_USER = "sr_readonly_user";
    private static final int CACHE_EXPIRE_HOURS = 1;
    private static final int MYSQL_ACCESS_DENIED_ERROR_CODE = 1045;
    private static final String MYSQL_INVALID_CREDENTIALS_SQL_STATE = "28000";
    private static final Cache<String, String> LOCAL_SECRETS_CACHE = CacheBuilder.newBuilder()
            .expireAfterWrite(CACHE_EXPIRE_HOURS, TimeUnit.HOURS)
            .build();

    public static Single<String> getLakehouseUserDetails(String secretName, DnpContextRx dnpContextRx) {
        String key = getCacheKey(secretName);
        ContextLogger logger = dnpContextRx.log();
        String cachedSecret = LOCAL_SECRETS_CACHE.getIfPresent(key);
        if (cachedSecret != null) {
            return Single.just(cachedSecret);
        }
        logger.debug(() -> "Fetching credentials from vault. key - " + key);
        return dnpContextRx.secret()
                .getGlobalSecret(LH_SECRET_SUBPATH, secretName)
                .doOnSuccess(secretValue ->
                        LOCAL_SECRETS_CACHE.put(key, secretValue)
                );
    }

    public static void invalidateLakehouseUserDetails(String secretName) {
        LOCAL_SECRETS_CACHE.invalidate(getCacheKey(secretName));
    }

    public static void resetMySqlPool(boolean isAdminPool, ContextLogger logger) {
        try {
            if (isAdminPool) {
                LakehouseMySQLClient.resetMySqlAdminPool();
            } else {
                LakehouseMySQLClient.resetMySqlPool();
            }
        } catch (Exception ex) {
            String poolType = isAdminPool ? "ADMIN_SHARED_POOL" : "SHARED_POOL";
            logger.warn("Failed to reset lakehouse pool: " + poolType + "error " + ex.getMessage());
        }
    }

    public static boolean isInvalidCredentialsError(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (isAccessDeniedByCode(current) || isAccessDeniedByMessage(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static String getCacheKey(String secretName) {
        return LH_SECRET_SUBPATH + "|" + secretName;
    }

    private static boolean isAccessDeniedByCode(Throwable throwable) {
        if (throwable instanceof DatabaseException) {
            DatabaseException dbEx = (DatabaseException) throwable;
            return dbEx.getErrorCode() == MYSQL_ACCESS_DENIED_ERROR_CODE
                    || MYSQL_INVALID_CREDENTIALS_SQL_STATE.equals(dbEx.getSqlState());
        }
        if (throwable instanceof SQLException) {
            SQLException sqlEx = (SQLException) throwable;
            return sqlEx.getErrorCode() == MYSQL_ACCESS_DENIED_ERROR_CODE
                    || MYSQL_INVALID_CREDENTIALS_SQL_STATE.equals(sqlEx.getSQLState());
        }
        return false;
    }

    private static boolean isAccessDeniedByMessage(Throwable throwable) {
        if (throwable.getMessage() == null) {
            return false;
        }
        String message = throwable.getMessage().toLowerCase(Locale.ROOT);
        return message.contains("access denied")
                || message.contains("authentication failed")
                || message.contains("invalid credentials");
    }
}
