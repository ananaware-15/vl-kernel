package com.tracelink.dnp.sdk.networkadminclient;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Data;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Document;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.NetworkAdministrationQueryServiceAssociatesSolutionResponseV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Payload;
import com.tracelink.dnp.pojos.networkadministration.resolveprocessnetworkresponsev1.NetworkAdministrationResolveProcessNetworkResponseV1;
import com.tracelink.dnp.pojos.networkadministration.resolveprocessnetworkv1.NetworkAdministrationResolveProcessNetworkV1;
import com.tracelink.dnp.utils.functional.Try;

import org.apache.commons.lang3.StringUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import io.reactivex.Single;

import static com.tracelink.dnp.sdk.networkadminclient.NetworkAdminClient.QUERY_SERVICE_ASSOCIATES_SOLUTION_V1;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class NetworkAdminClientTest {
    private DnpContextRx dnpContextRx;
    private TransportClientRx transportClientRx;
    private DnpContext dnpContext;
    private TransportClient transportClient;
    private Headers headers;
    private EventHeaders eventHeaders;
    private EventClientRx mockedEventClientRx;
    private EventClient mockedEventClient;
    private static final ContextLogger mockedContextLogger = UnitTestUtils
            .createUnitTestLogger(NetworkAdminClientTest.class);

    private static final String SOLUTION_ID_BY_SERVICE = "solutionId_service";
    private static final String SERVICE_ID = "serviceId";
    private static final String PROCESS_NETWORK_ID = "processNetworkId";
    private static final String APP_NAME = "appName";
    private static final String OWNER_ID = "ownerId";

    @Before
    public void beforeTest() {
        dnpContextRx = Mockito.mock(DnpContextRx.class);
        dnpContext = Mockito.mock(DnpContext.class);
        headers = Mockito.mock(Headers.class);
        eventHeaders = Mockito.mock(EventHeaders.class);
        transportClient = Mockito.mock((TransportClient.class));
        transportClientRx = Mockito.mock((TransportClientRx.class));
        mockedEventClientRx = Mockito.mock(EventClientRx.class);
        mockedEventClient = Mockito.mock(EventClient.class);


        when(dnpContextRx.headers()).thenReturn(headers);
        when(dnpContext.headers()).thenReturn(headers);
        when(headers.event()).thenReturn(eventHeaders);
        when(eventHeaders.dataSpace()).thenReturn("default");


        when(dnpContextRx.transport()).thenReturn(transportClientRx);
        when(dnpContext.transport()).thenReturn(transportClient);
        when(transportClientRx.events()).thenReturn(mockedEventClientRx);
        when(transportClient.events()).thenReturn(mockedEventClient);

    }

    @Test
    public void NOSServiceIdSolutionEmptyDocumentsIdRx() {
        List<Document> documents = Collections.EMPTY_LIST;
        when(mockedEventClientRx.send(eq(QUERY_SERVICE_ASSOCIATES_SOLUTION_V1), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1()
                        .withDocuments(documents)));

        NetworkAdminClient.getSolutionIdUsingServiceId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .test()
                .assertNoErrors();
    }

    @Test
    public void NOSServiceIdSolutionOneResultIdRx() {
        List<Document> documents = createDocumentsFromDatas(
                List.of(new Data()
                        .withFromId(SERVICE_ID)
                        .withToId(SOLUTION_ID_BY_SERVICE)));

        when(mockedEventClientRx.send(eq(QUERY_SERVICE_ASSOCIATES_SOLUTION_V1), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1()
                        .withDocuments(documents)));

        NetworkAdminClient.getSolutionIdUsingServiceId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .test()
                .assertNoErrors();
    }

    @Test
    public void NOSServiceIdSolutionMultipleResultsIdRx() {
        List<Document> documents = createDocumentsFromDatas(
                List.of(new Data()
                                .withFromId(SERVICE_ID)
                                .withToId(SOLUTION_ID_BY_SERVICE),
                        new Data()
                                .withFromId(SERVICE_ID)
                                .withToId("BAD_SOLUTION_ID")));

        when(mockedEventClientRx.send(eq(QUERY_SERVICE_ASSOCIATES_SOLUTION_V1), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1()
                        .withDocuments(documents)));

        NetworkAdminClient.getSolutionIdUsingServiceId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void NOSServiceIdSolutionEmptyDocumentsId() {
        List<Document> documents = Collections.EMPTY_LIST;
        when(mockedEventClient.send(eq(QUERY_SERVICE_ASSOCIATES_SOLUTION_V1), anyString(), any(), any(Class.class)))
                .thenReturn(Try.success(new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1()
                        .withDocuments(documents)));

        NetworkAdminClient.getSolutionIdUsingServiceId(SERVICE_ID, mockedEventClient, mockedContextLogger).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void NOSServiceIdSolutionOneResultId() {
        List<Document> documents = createDocumentsFromDatas(
                List.of(new Data()
                        .withFromId(SERVICE_ID)
                        .withToId(SOLUTION_ID_BY_SERVICE)));

        when(mockedEventClient.send(eq(QUERY_SERVICE_ASSOCIATES_SOLUTION_V1), anyString(), any(), any(Class.class)))
                .thenReturn(Try.success(new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1()
                        .withDocuments(documents)));

        NetworkAdminClient.getSolutionIdUsingServiceId(SERVICE_ID, mockedEventClient, mockedContextLogger).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void NOSServiceIdSolutionMultipleResultsId() {
        List<Document> documents = createDocumentsFromDatas(
                List.of(new Data()
                                .withFromId(SERVICE_ID)
                                .withToId(SOLUTION_ID_BY_SERVICE),
                        new Data()
                                .withFromId(SERVICE_ID)
                                .withToId("BAD_SOLUTION_ID")));

        when(mockedEventClient.send(eq(QUERY_SERVICE_ASSOCIATES_SOLUTION_V1), anyString(), any(), any(Class.class)))
                .thenReturn(Try.success(new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1()
                                .withDocuments(documents)));
        when(mockedEventClientRx.send(eq(QUERY_SERVICE_ASSOCIATES_SOLUTION_V1), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1()
                        .withDocuments(documents)));

        NetworkAdminClient.getSolutionIdUsingServiceId(SERVICE_ID, mockedEventClient, mockedContextLogger).toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);

        NetworkAdminClient.getSolutionIdUsingServiceId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void NOSResolveProcessNetworkIDMatch() {

        NetworkAdministrationResolveProcessNetworkResponseV1 resolveProcessNetworkResponseV1 =
                new NetworkAdministrationResolveProcessNetworkResponseV1()
                        .withProcessNetworkId(PROCESS_NETWORK_ID)
                        .withOwnerId(OWNER_ID)
                        .withAppName(APP_NAME);
        when(mockedEventClient.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Try.success(resolveProcessNetworkResponseV1));
        when(mockedEventClientRx.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Single.just(resolveProcessNetworkResponseV1));
        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClient, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .toSingle()
                .doOnSuccess(resolvedProcessNetworkId ->
                    assertEquals(PROCESS_NETWORK_ID, resolvedProcessNetworkId))
                .test()
                .assertNoErrors();

        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClientRx, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .doOnSuccess(resolvedProcessNetworkId ->
                        assertEquals(PROCESS_NETWORK_ID, resolvedProcessNetworkId))
                .test()
                .assertNoErrors();

    }

    @Test
    public void NOSResolveProcessNetworkIDNonMatch() {

        NetworkAdministrationResolveProcessNetworkResponseV1 resolveProcessNetworkResponseV1 =
                new NetworkAdministrationResolveProcessNetworkResponseV1()
                        .withProcessNetworkId(PROCESS_NETWORK_ID+ "_NOTMATCH")
                        .withOwnerId(OWNER_ID)
                        .withAppName(APP_NAME);
        when(mockedEventClient.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Try.success(resolveProcessNetworkResponseV1));
        when(mockedEventClientRx.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Single.just(resolveProcessNetworkResponseV1));
        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClient, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .toSingle()
                .doOnSuccess(resolvedProcessNetworkId ->
                        assertEquals(StringUtils.EMPTY, resolvedProcessNetworkId))
                .test()
                .assertNoErrors();

        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClientRx, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .doOnSuccess(resolvedProcessNetworkId ->
                        assertEquals(StringUtils.EMPTY, resolvedProcessNetworkId))
                .test()
                .assertNoErrors();

    }

    @Test
    public void NOSResolveProcessNetworkIDNotFoundException() {
        Exception err = new NotFoundException("Error");
        when(mockedEventClient.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Try.failure(err));
        when(mockedEventClientRx.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Single.error(err));

        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClient, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .toSingle()
                .test()
                .assertNoErrors();

        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClientRx, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .test()
                .assertNoErrors();
    }

    @Test
    public void NOSResolveProcessNetworkIDBadRequestException() {
        Exception err = new BadRequestException("Error");
        when(mockedEventClient.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Try.failure(err));
        when(mockedEventClientRx.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Single.error(err));

        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClient, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .toSingle()
                .test()
                .assertNoErrors();

        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClientRx, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .test()
                .assertNoErrors();
    }


    @Test
    public void NOSResolveProcessNetworkIDOtherException() {
        Exception err = new InternalServerErrorException("Error");
        when(mockedEventClient.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Try.failure(err));
        when(mockedEventClientRx.send(anyString(), anyString(), any(NetworkAdministrationResolveProcessNetworkV1.class), any(Class.class)))
                .thenReturn(Single.error(err));
        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClient, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .toSingle()
                .test()
                .assertError(err.getClass());

        NetworkAdminClient.resolveProcessNetwork(mockedContextLogger, mockedEventClientRx, APP_NAME, OWNER_ID, PROCESS_NETWORK_ID)
                .test()
                .assertError(err.getClass());
    }

    private List<Document> createDocumentsFromDatas(List<Data> dataList) {
        List<Document> documents = new ArrayList<>();
        for (Data data: dataList) {
            documents.add(new Document().withPayload(new Payload()
                    .withData(data)));
        }
        return documents;
    }
}
