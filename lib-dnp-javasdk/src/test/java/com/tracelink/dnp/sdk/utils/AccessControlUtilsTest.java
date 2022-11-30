package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.module.rx.DnpApplicationModuleHolderRx;
import org.junit.Before;
import org.junit.Test;

import java.util.Collections;
import java.util.List;

import static com.tracelink.dnp.sdk.utils.AccessControlUtils.initModuleAccessControlContext;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AccessControlUtilsTest {

    private ModuleContext moduleContext;

    @Before
    public void beforeEach() {
        moduleContext = ModuleContext.builder().build();
    }

    @Test
    public void initModuleAccessControlContextTest() {
        // test no link, no linkOff
        initModuleAccessControlContext(moduleContext, createHolderList(new ModuleNoLinkNoLinkOff()));
        assertFalse(moduleContext.isLinking());
        assertTrue(moduleContext.getLinkingOff().isEmpty());
        // test link disable, no linkOff
        initModuleAccessControlContext(moduleContext, createHolderList(new ModuleLinkDisableNoLinkOff()));
        assertFalse(moduleContext.isLinking());
        assertTrue(moduleContext.getLinkingOff().isEmpty());
        // test link enable with empty linkOff
        initModuleAccessControlContext(moduleContext, createHolderList(new ModuleLinkEnableWithEmptyLinkOff()));
        assertTrue(moduleContext.isLinking());
        assertTrue(moduleContext.getLinkingOff().isEmpty());
        // test link enable with non-empty linkOff
        initModuleAccessControlContext(moduleContext, createHolderList(new ModuleLinkEnableWithLinkOff()));
        assertTrue(moduleContext.isLinking());
        assertEquals(2, moduleContext.getLinkingOff().size());
        assertTrue(moduleContext.getLinkingOff().contains("wv:test1:v1"));
        assertTrue(moduleContext.getLinkingOff().contains("wv:test2:v1"));
    }

    private List<TLApplicationModuleHolder> createHolderList(DnpApplicationModuleRx moduleRx) {
        return Collections.singletonList(new DnpApplicationModuleHolderRx(moduleRx));
    }

    @TLApplicationModule(
            dataObjects = {"wv:test1:v1", "wv:test2:v1", "wv:test3:v1"}
    )
    public static class ModuleNoLinkNoLinkOff implements DnpApplicationModuleRx {
        @Override
        public void onStart(DnpContextRx context) {
        }

        @Override
        public void onFinish(DnpContextRx context) {
        }
    }

    @TLApplicationModule(
            linking = false,
            dataObjects = {"wv:test1:v1", "wv:test2:v1", "wv:test3:v1"}
    )
    public static class ModuleLinkDisableNoLinkOff implements DnpApplicationModuleRx {
        @Override
        public void onStart(DnpContextRx context) {
        }

        @Override
        public void onFinish(DnpContextRx context) {
        }
    }

    @TLApplicationModule(
            linking = true,
            linkingOff = {},
            dataObjects = {"wv:test1:v1", "wv:test2:v1", "wv:test3:v1"}
    )
    public static class ModuleLinkEnableWithEmptyLinkOff implements DnpApplicationModuleRx {
        @Override
        public void onStart(DnpContextRx context) {
        }

        @Override
        public void onFinish(DnpContextRx context) {
        }
    }

    @TLApplicationModule(
            linking = true,
            linkingOff = {"wv:test1:v1", "wv:test2:v1"},
            dataObjects = {"wv:test1:v1", "wv:test2:v1", "wv:test3:v1"}
    )
    public static class ModuleLinkEnableWithLinkOff implements DnpApplicationModuleRx {
        @Override
        public void onStart(DnpContextRx context) {
        }

        @Override
        public void onFinish(DnpContextRx context) {
        }
    }
}