package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.networkadministration.gettracelinkidbycompanyresponsev1.NetworkAdministrationGetTracelinkIdByCompanyResponseV1;
import com.tracelink.dnp.pojos.networkadministration.gettracelinkidbycompanyv1.NetworkAdministrationGetTracelinkIdByCompanyV1;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.util.json.JsonUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;

import static org.mockito.Mockito.times;


@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLDBClientBaseTest {

    private static TLDBClientRxImpl tldbClientRx;
    private static TLDBClientRxImpl tldbClientRxMock;
    private static final ContextLogger LOGGER = UnitTestUtils.createUnitTestLogger(TLDBClientBaseTest.class);

    @BeforeClass
    public static void createTLDBClientRxImpl() {
        TLDBDelegator tldbDelegator = Mockito.mock(TLDBDelegator.class);
        tldbClientRx = new TLDBClientRxImpl(tldbDelegator);
        tldbClientRxMock = PowerMockito.spy(tldbClientRx);
    }

    @Test
    public void testGetTLIDWithNoStandardPickList() throws Exception {
        TLROTSchemaInfoCache tlrotSchemaInfoCache = new TLROTSchemaInfoCache(LOGGER);
        TLROTSchemaInfoCache.ROTSchemaInfo rotSchemaInfo = tlrotSchemaInfoCache.createROTSchemaInfo();

        JsonNode rftText = JsonUtils.fromString("{\"fieldType\":\"rftText\",\"ftProperties\":{\"name\":\"suggestions\",\"isAuthorOrConsumerInputToOperation\":false,\"displayName\":\"suggestions\",\"maxLength\":100}}");
        JsonNode rftStandardPickListGlobal = JsonUtils.fromString("{\"fieldType\":\"rftStandardPickList\",\"ftProperties\":{\"name\":\"testStandardPickList\",\"formattedFieldName\":\"testStandardPickListFormatted\",\"standardPickListName\":\"testListName\",\"displayName\":\"TestStandardPickList\",\"standardPickListScope\":\"GLOBAL\",\"isAudited\":false}}");
        Map noRFTStandardPickList = Map.of("rftText", rftText, "rftStandardPickListGlobal", rftStandardPickListGlobal);
        rotSchemaInfo.setFieldType(noRFTStandardPickList);
        var tlId = tldbClientRx.getTLIDForStandardPickList(rotSchemaInfo, "someContextualOwnerId");
        Assert.assertNull(tlId);
    }

    @Test
    public void testGetTLIDWithCompanyStandardPickList() throws Exception {
        var tracelinkTLID = "TRACELINK";
        TLROTSchemaInfoCache tlrotSchemaInfoCache = new TLROTSchemaInfoCache(LOGGER);
        TLROTSchemaInfoCache.ROTSchemaInfo rotSchemaInfo = tlrotSchemaInfoCache.createROTSchemaInfo();
        var naaResponse = new NetworkAdministrationGetTracelinkIdByCompanyResponseV1();
        naaResponse.setTracelinkId(tracelinkTLID);

        PowerMockito.doReturn(naaResponse).when(tldbClientRxMock, "getTLID", Mockito.any(NetworkAdministrationGetTracelinkIdByCompanyV1.class));

        JsonNode rftText = JsonUtils.fromString("{\"fieldType\":\"rftText\",\"ftProperties\":{\"name\":\"suggestions\",\"isAuthorOrConsumerInputToOperation\":false,\"displayName\":\"suggestions\",\"maxLength\":100}}");
        JsonNode rftStandardPickListGlobal = JsonUtils.fromString("{\"fieldType\":\"rftStandardPickList\",\"ftProperties\":{\"name\":\"testStandardPickListGlobal\",\"formattedFieldName\":\"testStandardPickListFormatted\",\"standardPickListName\":\"testListName\",\"displayName\":\"TestStandardPickList\",\"standardPickListScope\":\"STANDARD\",\"isAudited\":false}}");
        JsonNode rftStandardPickListCompany1 = JsonUtils.fromString("{\"fieldType\":\"rftStandardPickList\",\"ftProperties\":{\"name\":\"testStandardPickListCompany1\",\"formattedFieldName\":\"testStandardPickListFormatted\",\"standardPickListName\":\"testListName1\",\"displayName\":\"TestStandardPickList1\",\"standardPickListScope\":\"COMPANY\",\"isAudited\":false}}");
        JsonNode rftStandardPickListCompany2 = JsonUtils.fromString("{\"fieldType\":\"rftStandardPickList\",\"ftProperties\":{\"name\":\"testStandardPickListCompany2\",\"formattedFieldName\":\"testStandardPickListFormatted\",\"standardPickListName\":\"testListName2\",\"displayName\":\"TestStandardPickList2\",\"standardPickListScope\":\"COMPANY\",\"isAudited\":false}}");
        Map noRFTStandardPickList = Map.of("rftText", rftText,
                "rftStandardPickListGlobal", rftStandardPickListGlobal,
                "rftStandardPickListCompany1", rftStandardPickListCompany1,
                "rftStandardPickListCompany2", rftStandardPickListCompany2);
        rotSchemaInfo.setFieldType(noRFTStandardPickList);
        var tlId = tldbClientRxMock.getTLIDForStandardPickList(rotSchemaInfo, "someContextualOwnerId");
        PowerMockito.verifyPrivate(tldbClientRxMock, times(1)).invoke("getTLID", Mockito.any(NetworkAdministrationGetTracelinkIdByCompanyV1.class));
        Assert.assertEquals(tracelinkTLID, tlId);
    }

    @Rule
    public ExpectedException expectedEx = ExpectedException.none();

    @Test
    public void testWithNullDnpContextShouldThrowException() throws Exception {
        expectedEx.expect(RuntimeException.class);
        expectedEx.expectMessage("Failed to fetch TLID for COMPANY scope");

        TLROTSchemaInfoCache tlrotSchemaInfoCache = new TLROTSchemaInfoCache(LOGGER);
        TLROTSchemaInfoCache.ROTSchemaInfo rotSchemaInfo = tlrotSchemaInfoCache.createROTSchemaInfo();

        JsonNode rftText = JsonUtils.fromString("{\"fieldType\":\"rftText\",\"ftProperties\":{\"name\":\"suggestions\",\"isAuthorOrConsumerInputToOperation\":false,\"displayName\":\"suggestions\",\"maxLength\":100}}");
        JsonNode rftStandardPickListGlobal = JsonUtils.fromString("{\"fieldType\":\"rftStandardPickList\",\"ftProperties\":{\"name\":\"testStandardPickListGlobal\",\"formattedFieldName\":\"testStandardPickListFormatted\",\"standardPickListName\":\"testListName\",\"displayName\":\"TestStandardPickList\",\"standardPickListScope\":\"STANDARD\",\"isAudited\":false}}");
        JsonNode rftStandardPickListCompany1 = JsonUtils.fromString("{\"fieldType\":\"rftStandardPickList\",\"ftProperties\":{\"name\":\"testStandardPickListCompany1\",\"formattedFieldName\":\"testStandardPickListFormatted\",\"standardPickListName\":\"testListName1\",\"displayName\":\"TestStandardPickList1\",\"standardPickListScope\":\"COMPANY\",\"isAudited\":false}}");
        JsonNode rftStandardPickListCompany2 = JsonUtils.fromString("{\"fieldType\":\"rftStandardPickList\",\"ftProperties\":{\"name\":\"testStandardPickListCompany2\",\"formattedFieldName\":\"testStandardPickListFormatted\",\"standardPickListName\":\"testListName2\",\"displayName\":\"TestStandardPickList2\",\"standardPickListScope\":\"COMPANY\",\"isAudited\":false}}");
        Map noRFTStandardPickList = Map.of("rftText", rftText,
                "rftStandardPickListGlobal", rftStandardPickListGlobal,
                "rftStandardPickListCompany1", rftStandardPickListCompany1,
                "rftStandardPickListCompany2", rftStandardPickListCompany2);
        rotSchemaInfo.setFieldType(noRFTStandardPickList);
        var tlId = tldbClientRx.getTLIDForStandardPickList(rotSchemaInfo, "someContextualOwnerId");

    }


}