package com.tracelink.dnp.sdk.context.cache;

import com.google.common.cache.CacheStats;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreeresponsev1.ActionAttributeAuditInfoTypeDef;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreeresponsev1.ActionAuditInfoTypeDefTypeDef;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreeresponsev1.MetadataManagerGetModelObjectTreeResponseV1;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreev1.MetadataManagerGetModelObjectTreeV1;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isA;

public class IdentityCacheTest {

    private static final String SCHEMA_ID = "schemaId";

    @BeforeClass
    public static void before() {
        System.setProperty("local", "false"); // cache is not utilized when running locally
        IdentityCache.clear();
    }

    @AfterClass
    public static void after() {
        IdentityCache.clear();
    }

    @Test
    public void testGetIdentityAttributes() {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);

        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(isA(String.class), isA(String.class),
                any(MetadataManagerGetModelObjectTreeV1.class), any(Class.class)))
                .thenReturn(Try.success(createTestModelObjectTree()));

        Single.fromCallable(() -> IdentityCache.getIdentityAttributes(SCHEMA_ID,
                mockedEventClient, mockedContextLogger)
                .onSuccess(attrList -> { // retrieved item not yet in cache
                    assertEquals(4, attrList.size());
                    assertEquals("attr1", attrList.get(0));
                    assertEquals("attr2", attrList.get(1));
                    assertEquals("attr3_dataAttr1", attrList.get(2));
                    assertEquals("attr4_dataAttr3", attrList.get(3));
                    CacheStats cacheStats = IdentityCache.getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(IdentityCache.getSize(), is(1L));
                }).onSuccess(attrList -> IdentityCache.getIdentityAttributes(SCHEMA_ID,
                        mockedEventClient, mockedContextLogger))
                .onSuccess(
                        attrList -> { // retrieved item not yet in cache
                            assertEquals(4, attrList.size());
                            assertEquals("attr1", attrList.get(0));
                            assertEquals("attr2", attrList.get(1));
                            assertEquals("attr3_dataAttr1", attrList.get(2));
                            assertEquals("attr4_dataAttr3", attrList.get(3));
                            CacheStats cacheStats = IdentityCache.getStats();
                            assertThat(cacheStats.hitCount(), is(1L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(IdentityCache.getSize(), is(1L));
                        }))
                .test()
                .assertNoErrors();
    }

    private MetadataManagerGetModelObjectTreeResponseV1 createTestModelObjectTree() {
        
        var attr1  = new ActionAttributeAuditInfoTypeDef().withName("attr1").withDisplayIdentity(true);
        var attr2  = new ActionAttributeAuditInfoTypeDef().withName("attr2").withDisplayIdentity(true);

        var dataAttr1  = new ActionAttributeAuditInfoTypeDef().withName("dataAttr1").withDisplayIdentity(true);
        var dataAttr2  = new ActionAttributeAuditInfoTypeDef().withName("dataAttr2").withDisplayIdentity(false);
        var attr3TypeDef = new ActionAuditInfoTypeDefTypeDef().withAttributes(List.of(dataAttr1, dataAttr2));
        var attr3 = new ActionAttributeAuditInfoTypeDef().withName("attr3").withTypedef(attr3TypeDef);
        
        var dataAttr3  = new ActionAttributeAuditInfoTypeDef().withName("dataAttr3").withDisplayIdentity(true);
        var dataAttr4  = new ActionAttributeAuditInfoTypeDef().withName("dataAttr4").withDisplayIdentity(false);
        var attr4TypeDef = new ActionAuditInfoTypeDefTypeDef().withAttributes(List.of(dataAttr3, dataAttr4));
        var attr4 = new ActionAttributeAuditInfoTypeDef().withName("attr4").withTypedef(attr4TypeDef);

        var attr5  = new ActionAttributeAuditInfoTypeDef().withName("attr2");


        return new MetadataManagerGetModelObjectTreeResponseV1()
                .withAttributes(List.of(attr1, attr3, attr4, attr2, attr5));
    }

}