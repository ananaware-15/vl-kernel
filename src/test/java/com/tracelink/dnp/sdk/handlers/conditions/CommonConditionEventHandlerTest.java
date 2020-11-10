/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.conditions;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.conditions.TLCondition;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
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
import static org.mockito.Mockito.doReturn;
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
public class CommonConditionEventHandlerTest extends TestCase {
    private static final String FROM_STATE = "original";
    private static final String TO_STATE = "new";
    private static final String OBJECT_TYPE = "typeDef";

    private static DnpContextRx context;
    private static CommonConditionEventHandler handler;
    private static CommonConditionV1 event;

    private static TransitionKey defaultKey = new TransitionKey(FROM_STATE, TO_STATE, OBJECT_TYPE);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", CommonConditionEventHandlerTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        context = spy(DnpContextRx.class);
        when(context.log()).thenReturn(mock(ContextLogger.class));
        handler = spy(CommonConditionEventHandler.class);
        handler.moduleContext =  new ModuleContext.ModuleContextBuilder().withModuleType("java").build();
        event = new CommonConditionV1();
    }

    @AfterClass
    public static void afterClass() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", CommonConditionEventHandlerTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeTest() {
        TLCondition defaultCondition = spy(new TLCondition() {
            @Override
            public Single<Boolean> evaluateCondition(DnpContextRx dnpContextRx, TLObject tlObject) {
                return Single.just(Boolean.valueOf(((CommonConditionV1) tlObject).getData().getPayloadRef()));
            }
        });

        handler.conditionMap = new HashMap<>();
        handler.conditionMap.put(defaultKey, defaultCondition);
    }

    @Test
    public void testSuccess() {
        event.withData(new Data().withFromState(new WorkflowState().withBaseState(FROM_STATE))
                .withToState(new WorkflowState().withBaseState(TO_STATE)).withObjectType(OBJECT_TYPE)
        .withPayloadRef("true"));
        CommonConditionResponseV1 response = handler.processEvent(context, event).blockingGet();

        assertTrue(response.getData().getIsConditionSuccess());

        TLCondition tlCondition = (TLCondition) handler.conditionMap.get(defaultKey);
        verify(tlCondition, times(1)).evaluateCondition(any(), any());

    }

    @Test
    public void testNoConditionInMap() {
        event.withData(new Data().withFromState(new WorkflowState().withBaseState("differentState"))
                .withToState(new WorkflowState().withBaseState(TO_STATE)).withObjectType(OBJECT_TYPE)
                .withPayloadRef("true"));
        CommonConditionResponseV1 response = handler.processEvent(context, event).blockingGet();

        assertTrue(response.getData().getIsConditionSuccess());

        TLCondition tlCondition = (TLCondition) handler.conditionMap.get(defaultKey);
        verify(tlCondition, never()).evaluateCondition(any(), any());
    }

    @Test
    public void testConditionFailed() {
        event.withData(new Data().withFromState(new WorkflowState().withBaseState(FROM_STATE))
                .withToState(new WorkflowState().withBaseState(TO_STATE)).withObjectType(OBJECT_TYPE)
                .withPayloadRef("false"));
        CommonConditionResponseV1 response = handler.processEvent(context, event).blockingGet();

        assertFalse(response.getData().getIsConditionSuccess());

        TLCondition tlCondition = (TLCondition) handler.conditionMap.get(defaultKey);
        verify(tlCondition, times(1)).evaluateCondition(any(), any());
    }
}
