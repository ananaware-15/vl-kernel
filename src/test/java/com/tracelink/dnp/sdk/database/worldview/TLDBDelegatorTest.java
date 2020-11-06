package com.tracelink.dnp.sdk.database.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.wv.common.util.Guid;
import org.junit.Test;
import org.powermock.reflect.Whitebox;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class TLDBDelegatorTest {

    @Test
    public void readContextTest() throws Exception {
        TLDBDelegator delegator = TLDBDelegator.builder().build();
        TLDBDelegator.ReadContextPack contextPack = new TLDBDelegator.ReadContextPack();
        // create context pack
        ReadContext readContext = ReadContext.builder().setKeyOnly(true).setLuceneFieldsOnly(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setReadContext(readContext);
        // gen internal context
        com.tracelink.wv.common.model.context.ReadContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalReadContext", contextPack);
        assertEquals(contextPack.getOwnerId(), internalContext.getOwnerId().get());
        assertEquals(contextPack.getRequesterMemberships(), internalContext.getRequesterMemberships());
        assertEquals(contextPack.getContextLogger(), internalContext.getLogger());
        assertEquals(contextPack.getReadContext().isKeyOnly(), internalContext.isKeyOnly());
        assertEquals(contextPack.getReadContext().isLuceneFieldsOnly(), internalContext.isLuceneFieldsOnly());
        // test if keyOnly and luceneFieldsOnly are false by default
        ReadContext defaultReadContext = ReadContext.builder().build();
        assertFalse(defaultReadContext.isKeyOnly());
        assertFalse(defaultReadContext.isLuceneFieldsOnly());
    }

    @Test
    public void writeContextTest() throws Exception {
        TLDBDelegator delegator = TLDBDelegator.builder().build();
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);
        assertEquals(contextPack.getOwnerId(), internalContext.getOwnerId().get());
        assertEquals(contextPack.getRequesterMemberships(), internalContext.getRequesterMemberships());
        assertEquals(contextPack.getContextLogger(), internalContext.getLogger());
        assertEquals(contextPack.getWriteContext().isSkipVerChk(), internalContext.isSkipVerChk());
    }
}
