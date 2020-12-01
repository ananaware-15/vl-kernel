package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Completable;
import org.junit.Test;

import java.util.List;

import static com.tracelink.dnp.sdk.utils.AccessControlUtils.initModuleAccessControlContext;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccessControlUtilsTest {

    @Test
    public void initModuleAccessControlContextTest() {
        ModuleContext moduleContext = ModuleContext.builder().build();
        // test no link, no linkOff
        initModuleAccessControlContext(moduleContext, List.of(ModuleNoLinkNoLinkOff.class));
        assertFalse(moduleContext.isLinking());
        assertTrue(moduleContext.getLinkingOff().isEmpty());
        // test link disable, no linkOff
        initModuleAccessControlContext(moduleContext, List.of(ModuleLinkDisableNoLinkOff.class));
        assertFalse(moduleContext.isLinking());
        assertTrue(moduleContext.getLinkingOff().isEmpty());
        // test link enable with empty linkOff
        initModuleAccessControlContext(moduleContext, List.of(ModuleLinkEnableWithEmptyLinkOff.class));
        assertTrue(moduleContext.isLinking());
        assertTrue(moduleContext.getLinkingOff().isEmpty());
        // test link enable with non-empty linkOff
        initModuleAccessControlContext(moduleContext, List.of(ModuleLinkEnableWithLinkOff.class));
        assertTrue(moduleContext.isLinking());
        assertEquals(2, moduleContext.getLinkingOff().size());
        assertTrue(moduleContext.getLinkingOff().contains("wv:test1:v1"));
        assertTrue(moduleContext.getLinkingOff().contains("wv:test2:v1"));
    }

    @TLApplicationModule(
            dataObjects = {"wv:test1:v1", "wv:test2:v1", "wv:test3:v1"}
    )
    public static class ModuleNoLinkNoLinkOff implements DnpApplicationModuleRx {
        @Override
        public Completable onStart(DnpContextRx context) { return null;}

        @Override
        public Completable onFinish(DnpContextRx context) {return null;}
    }

    @TLApplicationModule(
            linking = false,
            dataObjects = {"wv:test1:v1", "wv:test2:v1", "wv:test3:v1"}
    )
    public static class ModuleLinkDisableNoLinkOff implements DnpApplicationModuleRx {
        @Override
        public Completable onStart(DnpContextRx context) { return null;}

        @Override
        public Completable onFinish(DnpContextRx context) {return null;}
    }

    @TLApplicationModule(
            linking = true,
            linkingOff = {},
            dataObjects = {"wv:test1:v1", "wv:test2:v1", "wv:test3:v1"}
    )
    public static class ModuleLinkEnableWithEmptyLinkOff implements DnpApplicationModuleRx {
        @Override
        public Completable onStart(DnpContextRx context) { return null;}

        @Override
        public Completable onFinish(DnpContextRx context) {return null;}
    }

    @TLApplicationModule(
            linking = true,
            linkingOff = {"wv:test1:v1", "wv:test2:v1"},
            dataObjects = {"wv:test1:v1", "wv:test2:v1", "wv:test3:v1"}
    )
    public static class ModuleLinkEnableWithLinkOff implements DnpApplicationModuleRx {
        @Override
        public Completable onStart(DnpContextRx context) { return null;}

        @Override
        public Completable onFinish(DnpContextRx context) {return null;}
    }
}