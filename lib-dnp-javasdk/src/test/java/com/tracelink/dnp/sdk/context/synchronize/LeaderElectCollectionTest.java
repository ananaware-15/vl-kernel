package com.tracelink.dnp.sdk.context.synchronize;

import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class LeaderElectCollectionTest {

    @Test
    public void testClose() {
        LeaderElectCollection collection = new LeaderElectCollection();

        List<LeaderElectClient> clients = IntStream.range(0, 3)
                .mapToObj(i -> collection.computeIfAbsent(String.valueOf(i),
                        (name -> Mockito.spy(Mockito.mock(LeaderElectClient.class)))))
                .collect(Collectors.toList());

        collection.close();
        clients.forEach(client -> Mockito.verify(client).close());
        assertThat(collection.clients().isEmpty(), is(true));
    }
}
