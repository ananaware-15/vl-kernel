package io.vertx.core.spi.cluster;

import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.spi.cluster.impl.selector.TLSelectors;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.Collections;

import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
@RunWith(MockitoJUnitRunner.class)
public class TLNodeSelectorTest {

    @Mock
    private Vertx vertx;

    @Mock
    private ClusterManager clusterManager;

    private TLNodeSelector nodeSelector;
    private TLSelectors selectors;

    @Before
    public void setUp() throws NoSuchFieldException, IllegalAccessException {
        nodeSelector = new TLNodeSelector();
        nodeSelector.init(vertx, clusterManager);

        selectors = Mockito.spy(new TLSelectors(clusterManager));
        nodeSelector.init(selectors);
    }

    @Test
    public void testSelectForSend() {
        Message<String> message = mock(Message.class);
        when(message.address()).thenReturn("test-address");
        when(message.isSend()).thenReturn(true);

        nodeSelector.selectForSend(message, Promise.promise());

        verify(message).isSend();
        verify(selectors).withSelector(eq(message), any(Promise.class), any());
    }

    @Test
    public void testSelectForPublish() {
        Message<String> message = mock(Message.class);
        when(message.address()).thenReturn("test-address");
        when(message.isSend()).thenReturn(false);

        nodeSelector.selectForPublish(message, Promise.promise());

        verify(message).isSend();
        verify(selectors).withSelector(eq(message), any(Promise.class), any());
    }

    @Test
    public void testRegistrationsUpdated() {
        RegistrationUpdateEvent event = mock(RegistrationUpdateEvent.class);
        var registrations = Collections.singletonList(new RegistrationInfo());
        when(event.address()).thenReturn("test-address");
        when(event.registrations()).thenReturn(registrations);

        nodeSelector.registrationsUpdated(event);

        verify(selectors).dataReceived(eq("test-address"), eq(registrations), eq(true));
    }

    @Test
    public void testRegistrationsLost() {
        nodeSelector.registrationsLost();

        verify(selectors).dataLost();
    }

    @Test
    public void testWantsUpdatesFor() {
        when(selectors.hasEntryFor("test-address")).thenReturn(true);

        assertTrue(nodeSelector.wantsUpdatesFor("test-address"));
    }
}
