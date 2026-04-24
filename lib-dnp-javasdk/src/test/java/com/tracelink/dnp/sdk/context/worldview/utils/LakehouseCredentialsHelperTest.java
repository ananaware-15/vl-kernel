package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.sql.SQLException;

import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.LH_ADMIN_USER;
import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.LH_DML_USER;
import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.LH_READ_ONLY_USER;
import static com.tracelink.dnp.sdk.context.worldview.utils.LakehouseCredentialsHelper.LH_SECRET_SUBPATH;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verifyNoInteractions;

public class LakehouseCredentialsHelperTest {

    private DnpContextRx dnpContextRx;
    private SecretClientRx secretClientRx;
    private ContextLogger contextLogger;

    @Before
    public void setUp() throws Exception {
        dnpContextRx = Mockito.mock(DnpContextRx.class);
        secretClientRx = Mockito.mock(SecretClientRx.class);
        contextLogger = Mockito.mock(ContextLogger.class);

        Mockito.when(dnpContextRx.secret()).thenReturn(secretClientRx);
        Mockito.when(dnpContextRx.log()).thenReturn(contextLogger);

        LakehouseCredentialsHelper.invalidateLakehouseUserDetails(LH_DML_USER);
        LakehouseCredentialsHelper.invalidateLakehouseUserDetails(LH_ADMIN_USER);
        LakehouseCredentialsHelper.invalidateLakehouseUserDetails(LH_READ_ONLY_USER);
    }

    @Test
    public void testGetLakehouseUserDetailsCachesValueAndAvoidsRepeatedVaultFetch() {
        Mockito.when(secretClientRx.getGlobalSecret(LH_SECRET_SUBPATH, LH_DML_USER))
                .thenReturn(Single.just("pass-v1"));

        String first = LakehouseCredentialsHelper.getLakehouseUserDetails(LH_DML_USER, dnpContextRx).blockingGet();
        String second = LakehouseCredentialsHelper.getLakehouseUserDetails(LH_DML_USER, dnpContextRx).blockingGet();

        assertEquals("pass-v1", first);
        assertEquals("pass-v1", second);
        Mockito.verify(secretClientRx, times(1)).getGlobalSecret(LH_SECRET_SUBPATH, LH_DML_USER);
    }

    @Test
    public void testCacheReturnsStaleValueUntilInvalidatedThenFetchesLatestSecret() {
        Mockito.when(secretClientRx.getGlobalSecret(LH_SECRET_SUBPATH, LH_DML_USER))
                .thenReturn(Single.just("stale-pass"), Single.just("rotated-pass"));

        String first = LakehouseCredentialsHelper.getLakehouseUserDetails(LH_DML_USER, dnpContextRx).blockingGet();
        String second = LakehouseCredentialsHelper.getLakehouseUserDetails(LH_DML_USER, dnpContextRx).blockingGet();

        LakehouseCredentialsHelper.invalidateLakehouseUserDetails(LH_DML_USER);
        String third = LakehouseCredentialsHelper.getLakehouseUserDetails(LH_DML_USER, dnpContextRx).blockingGet();

        assertEquals("stale-pass", first);
        assertEquals("stale-pass", second);
        assertEquals("rotated-pass", third);
        Mockito.verify(secretClientRx, times(2)).getGlobalSecret(LH_SECRET_SUBPATH, LH_DML_USER);
    }

    @Test
    public void testInvalidateLakehouseUserDetailsOnlyClearsRequestedSecret() {
        Mockito.when(secretClientRx.getGlobalSecret(LH_SECRET_SUBPATH, LH_DML_USER))
                .thenReturn(Single.just("dml-v1"), Single.just("dml-v2"));
        Mockito.when(secretClientRx.getGlobalSecret(LH_SECRET_SUBPATH, LH_ADMIN_USER))
                .thenReturn(Single.just("admin-v1"));

        String dmlFirst = LakehouseCredentialsHelper.getLakehouseUserDetails(LH_DML_USER, dnpContextRx).blockingGet();
        String adminFirst = LakehouseCredentialsHelper.getLakehouseUserDetails(LH_ADMIN_USER, dnpContextRx)
                .blockingGet();

        LakehouseCredentialsHelper.invalidateLakehouseUserDetails(LH_DML_USER);

        String dmlSecond = LakehouseCredentialsHelper.getLakehouseUserDetails(LH_DML_USER, dnpContextRx).blockingGet();
        String adminSecond = LakehouseCredentialsHelper.getLakehouseUserDetails(LH_ADMIN_USER, dnpContextRx)
                .blockingGet();

        assertEquals("dml-v1", dmlFirst);
        assertEquals("dml-v2", dmlSecond);
        assertEquals("admin-v1", adminFirst);
        assertEquals("admin-v1", adminSecond);
        Mockito.verify(secretClientRx, times(2)).getGlobalSecret(LH_SECRET_SUBPATH, LH_DML_USER);
        Mockito.verify(secretClientRx, times(1)).getGlobalSecret(LH_SECRET_SUBPATH, LH_ADMIN_USER);
    }

    @Test
    public void testIsInvalidCredentialsErrorMatchesMysqlErrorCode() {
        SQLException sqlException = new SQLException("Access denied", "HY000", 1045);
        assertTrue(LakehouseCredentialsHelper.isInvalidCredentialsError(sqlException));
    }

    @Test
    public void testIsInvalidCredentialsErrorMatchesMysqlSqlState() {
        SQLException sqlException = new SQLException("auth failed", "28000", 0);
        assertTrue(LakehouseCredentialsHelper.isInvalidCredentialsError(sqlException));
    }

    @Test
    public void testIsInvalidCredentialsErrorMatchesNestedCause() {
        Throwable wrapped = new RuntimeException("outer", new SQLException("Access denied", "HY000", 1045));
        assertTrue(LakehouseCredentialsHelper.isInvalidCredentialsError(wrapped));
    }

    @Test
    public void testIsInvalidCredentialsErrorMatchesMessageFallback() {
        Throwable wrapped = new RuntimeException("invalid credentials for starrocks user");
        assertTrue(LakehouseCredentialsHelper.isInvalidCredentialsError(wrapped));
    }

    @Test
    public void testIsInvalidCredentialsErrorMatchesAuthenticationFailedMessage() {
        Throwable wrapped = new RuntimeException("Authentication failed while connecting to starrocks");
        assertTrue(LakehouseCredentialsHelper.isInvalidCredentialsError(wrapped));
    }

    @Test
    public void testIsInvalidCredentialsErrorIsFalseForOtherFailures() {
        Throwable notAuthError = new RuntimeException("socket timeout");
        assertFalse(LakehouseCredentialsHelper.isInvalidCredentialsError(notAuthError));
    }

    @Test
    public void testResetMySqlPoolForRegularPoolDoesNotWarn() {

        LakehouseCredentialsHelper.resetMySqlPool(false, contextLogger);

        verifyNoInteractions(contextLogger);
    }

    @Test
    public void testResetMySqlPoolForAdminPoolDoesNotWarn() {

        LakehouseCredentialsHelper.resetMySqlPool(true, contextLogger);

        verifyNoInteractions(contextLogger);
    }
}
