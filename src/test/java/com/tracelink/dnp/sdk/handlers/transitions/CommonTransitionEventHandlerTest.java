/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.transitions;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.transitions.TLTransition;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.pojos.common.transitionv1.Data;
import com.tracelink.dnp.pojos.common.transitionv1.WorkflowState;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.TransitionKey;

import junit.framework.TestCase;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;

import io.reactivex.Single;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({DnpContextRx.class})
public class CommonTransitionEventHandlerTest extends TestCase {
    private static final String FROM_STATE = "original";
    private static final String TO_STATE = "new";
    private static final String OBJECT_TYPE = "typeDef";

    private static DnpContextRx context;
    private static CommonTransitionEventHandler handler;
    private static CommonTransitionV1 event;

    private static TransitionKey defaultKey = new TransitionKey(FROM_STATE, TO_STATE, OBJECT_TYPE);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", CommonTransitionEventHandlerTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        context = spy(DnpContextRx.class);
        when(context.log()).thenReturn(mock(ContextLogger.class));
        handler = spy(CommonTransitionEventHandler.class);
        handler.moduleContext =  new ModuleContext.ModuleContextBuilder().withModuleType("java").build();
        event = new CommonTransitionV1();
    }

    @AfterClass
    public static void afterClass() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", CommonTransitionEventHandlerTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeTest() {
        TLTransition defaultTransition = spy(new TLTransition() {
            @Override
            public Single<Boolean> triggerTransition(DnpContextRx dnpContextRx, TLObject tlObject) {
                return Single.just(Boolean.valueOf(((CommonTransitionV1) tlObject).getData().getPayloadRef()));
            }
        });

        handler.transitionMap = new HashMap<>();
        handler.transitionMap.put(defaultKey, defaultTransition);
    }

    @Test
    public void testSuccess() {
        event.withData(new Data().withFromState(new WorkflowState().withBaseState(FROM_STATE))
                .withToState(new WorkflowState().withBaseState(TO_STATE)).withObjectType(OBJECT_TYPE)
        .withPayloadRef("true"));
        CommonTransitionResponseV1 response = handler.processEvent(context, event).blockingGet();

        assertTrue(response.getData().getIsTransitionSuccess());

        TLTransition TLTransition = (TLTransition) handler.transitionMap.get(defaultKey);
        verify(TLTransition, times(1)).triggerTransition(any(), any());

    }

    @Test
    public void testNoConditionInMap() {
        event.withData(new Data().withFromState(new WorkflowState().withBaseState("differentState"))
                .withToState(new WorkflowState().withBaseState(TO_STATE)).withObjectType(OBJECT_TYPE)
                .withPayloadRef("true"));
        CommonTransitionResponseV1 response = handler.processEvent(context, event).blockingGet();

        assertTrue(response.getData().getIsTransitionSuccess());

        TLTransition TLTransition = (TLTransition) handler.transitionMap.get(defaultKey);
        verify(TLTransition, never()).triggerTransition(any(), any());
    }

    @Test
    public void testTransitionFailed() {
        event.withData(new Data().withFromState(new WorkflowState().withBaseState(FROM_STATE))
                .withToState(new WorkflowState().withBaseState(TO_STATE)).withObjectType(OBJECT_TYPE)
                .withPayloadRef("false"));
        CommonTransitionResponseV1 response = handler.processEvent(context, event).blockingGet();

        assertFalse(response.getData().getIsTransitionSuccess());

        TLTransition TLTransition = (TLTransition) handler.transitionMap.get(defaultKey);
        verify(TLTransition, times(1)).triggerTransition(any(), any());
    }
}
