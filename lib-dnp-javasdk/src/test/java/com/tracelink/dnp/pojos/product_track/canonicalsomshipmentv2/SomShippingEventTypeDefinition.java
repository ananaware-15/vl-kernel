
package com.tracelink.dnp.pojos.product_track.canonicalsomshipmentv2;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyDescription;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.annotation.JsonValue;

import javax.annotation.processing.Generated;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


/**
 * SOM Shipping Event Type Definition.
 * SOM Shipping Event Type Definition.
 * 
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
    "eventDateTime",
    "isDropShipment",
    "orderItemList",
    "aggregationInspection",
    "contractType",
    "exitPort",
    "deliveryInspectionDate",
    "serialNumberList",
    "receiverInformation",
    "transactionTime",
    "deliveryInspectionNote",
    "shipmentType",
    "supplyType",
    "isDeliveryComplete",
    "eventLocationInformation",
    "shipFromCountryCode",
    "deliveryNumber",
    "isCorrectedShipment",
    "eventTimeZoneOffset",
    "carrierInformation",
    "salesDistributionType",
    "comments",
    "senderInformation",
    "plantLocationInformation",
    "portalAccessCode",
    "directPurchase",
    "contractNumber",
    "transactionDate",
    "deliveryInspection",
    "receivedDirectPurchaseFromPreviousWholesaleDistributor",
    "warehouseOperatorName",
    "originalDeliveryNumber",
    "removeFromCirculation",
    "shipToCountryCode",
    "entryPort",
    "deliverySubType",
    "isDisaggregatedFromParent",
    "fundingSource",
    "transactionIdentifierList"
})
public class SomShippingEventTypeDefinition {

    /**
     * Event Date Time.
     * Event Date Time.
     * 
     */
    @JsonProperty("eventDateTime")
    @JsonPropertyDescription("Event Date Time")
    private String eventDateTime;
    /**
     * Is Drop Shipment.
     * Is Drop Shipment.
     * 
     */
    @JsonProperty("isDropShipment")
    @JsonPropertyDescription("Is Drop Shipment")
    private Boolean isDropShipment;
    @JsonProperty("orderItemList")
    private List<OrderItemTypeDefinition> orderItemList = new ArrayList<OrderItemTypeDefinition>();
    /**
     * Aggregation Inspection.
     * Aggregation Inspection.
     * 
     */
    @JsonProperty("aggregationInspection")
    @JsonPropertyDescription("Aggregation Inspection")
    private String aggregationInspection;
    /**
     * contractType.
     * Contract Type.
     * 
     */
    @JsonProperty("contractType")
    @JsonPropertyDescription("Contract Type")
    private ContractType contractType;
    /**
     * Exit Port.
     * Exit Port.
     * 
     */
    @JsonProperty("exitPort")
    @JsonPropertyDescription("Exit Port")
    private String exitPort;
    /**
     * Delivery Inspection Date.
     * Delivery Inspection Date.
     * 
     */
    @JsonProperty("deliveryInspectionDate")
    @JsonPropertyDescription("Delivery Inspection Date")
    private String deliveryInspectionDate;
    @JsonProperty("serialNumberList")
    private List<NamedSerialNumberListTypeDefinition> serialNumberList = new ArrayList<NamedSerialNumberListTypeDefinition>();
    /**
     * Receiver Information Type Definition.
     * Receiver Information Type Definition.
     * 
     */
    @JsonProperty("receiverInformation")
    @JsonPropertyDescription("Receiver Information Type Definition")
    private ReceiverInformationTypeDefinition receiverInformation;
    /**
     * Transaction Time.
     * Transaction Time.
     * 
     */
    @JsonProperty("transactionTime")
    @JsonPropertyDescription("Transaction Time")
    private String transactionTime;
    /**
     * Delivery Inspection Note.
     * Delivery Inspection Note.
     * 
     */
    @JsonProperty("deliveryInspectionNote")
    @JsonPropertyDescription("Delivery Inspection Note")
    private String deliveryInspectionNote;
    /**
     * Shipment Type.
     * Shipment Type.
     * 
     */
    @JsonProperty("shipmentType")
    @JsonPropertyDescription("Shipment Type")
    private ShipmentType shipmentType;
    /**
     * Supply Type.
     * Supply Type.
     * 
     */
    @JsonProperty("supplyType")
    @JsonPropertyDescription("Supply Type")
    private SupplyType supplyType;
    /**
     * Is Delivery Complete.
     * Is Delivery Complete.
     * 
     */
    @JsonProperty("isDeliveryComplete")
    @JsonPropertyDescription("Is Delivery Complete")
    private Boolean isDeliveryComplete;
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("eventLocationInformation")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition eventLocationInformation;
    /**
     * Ship From Country Code.
     * Ship From Country Code.
     * 
     */
    @JsonProperty("shipFromCountryCode")
    @JsonPropertyDescription("Ship From Country Code")
    private String shipFromCountryCode;
    /**
     * Delivery Number.
     * Delivery Number.
     * 
     */
    @JsonProperty("deliveryNumber")
    @JsonPropertyDescription("Delivery Number")
    private String deliveryNumber;
    /**
     * Is Corrected Shipment.
     * Is Corrected Shipment.
     * 
     */
    @JsonProperty("isCorrectedShipment")
    @JsonPropertyDescription("Is Corrected Shipment")
    private Boolean isCorrectedShipment;
    /**
     * Event Time Zone Offset.
     * Event Time Zone Offset.
     * 
     */
    @JsonProperty("eventTimeZoneOffset")
    @JsonPropertyDescription("Event Time Zone Offset")
    private String eventTimeZoneOffset;
    @JsonProperty("carrierInformation")
    private List<CarrierInformationTypeDefinition> carrierInformation = new ArrayList<CarrierInformationTypeDefinition>();
    /**
     * Sales Distribution Type.
     * Sales Distribution Type.
     * 
     */
    @JsonProperty("salesDistributionType")
    @JsonPropertyDescription("Sales Distribution Type")
    private SalesDistributionType salesDistributionType;
    /**
     * Comments.
     * Comments.
     * 
     */
    @JsonProperty("comments")
    @JsonPropertyDescription("Comments")
    private String comments;
    /**
     * Sender Information Type Definition.
     * Sender Information Type Definition.
     * 
     */
    @JsonProperty("senderInformation")
    @JsonPropertyDescription("Sender Information Type Definition")
    private SenderInformationTypeDefinition senderInformation;
    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("plantLocationInformation")
    @JsonPropertyDescription("Compliance Location Identifier Type Definition")
    private ComplianceLocationIdentifierTypeDefinition plantLocationInformation;
    /**
     * Portal Access Code.
     * Portal Access Code.
     * 
     */
    @JsonProperty("portalAccessCode")
    @JsonPropertyDescription("Portal Access Code")
    private String portalAccessCode;
    /**
     * Direct Purchase Type Definition.
     * Direct Purchase Type Definition.
     * 
     */
    @JsonProperty("directPurchase")
    @JsonPropertyDescription("Direct Purchase Type Definition")
    private DirectPurchaseTypeDefinition directPurchase;
    /**
     * Contract Number.
     * Contract Number.
     * 
     */
    @JsonProperty("contractNumber")
    @JsonPropertyDescription("Contract Number")
    private String contractNumber;
    /**
     * Transaction Date.
     * Transaction Date.
     * 
     */
    @JsonProperty("transactionDate")
    @JsonPropertyDescription("Transaction Date")
    private String transactionDate;
    /**
     * Delivery Inspection.
     * Delivery Inspection.
     * 
     */
    @JsonProperty("deliveryInspection")
    @JsonPropertyDescription("Delivery Inspection")
    private String deliveryInspection;
    /**
     * Received Direct Purchase Type Definition.
     * Received Direct Purchase Type Definition.
     * 
     */
    @JsonProperty("receivedDirectPurchaseFromPreviousWholesaleDistributor")
    @JsonPropertyDescription("Received Direct Purchase Type Definition")
    private ReceivedDirectPurchaseTypeDefinition receivedDirectPurchaseFromPreviousWholesaleDistributor;
    /**
     * Warehouse Operator Name.
     * Warehouse Operator Name.
     * 
     */
    @JsonProperty("warehouseOperatorName")
    @JsonPropertyDescription("Warehouse Operator Name")
    private String warehouseOperatorName;
    /**
     * Original Delivery Number.
     * Original Delivery Number.
     * 
     */
    @JsonProperty("originalDeliveryNumber")
    @JsonPropertyDescription("Original Delivery Number")
    private String originalDeliveryNumber;
    /**
     * Remove From Circulation.
     * Remove From Circulation.
     * 
     */
    @JsonProperty("removeFromCirculation")
    @JsonPropertyDescription("Remove From Circulation")
    private String removeFromCirculation;
    /**
     * Ship To Country Code.
     * Ship To Country Code.
     * 
     */
    @JsonProperty("shipToCountryCode")
    @JsonPropertyDescription("Ship To Country Code")
    private String shipToCountryCode;
    /**
     * Entry Port.
     * Entry Port.
     * 
     */
    @JsonProperty("entryPort")
    @JsonPropertyDescription("Entry Port")
    private String entryPort;
    /**
     * Delivery Sub Type.
     * Delivery Sub Type.
     * 
     */
    @JsonProperty("deliverySubType")
    @JsonPropertyDescription("Delivery Sub Type")
    private String deliverySubType;
    /**
     * Is Disaggregated From Parent.
     * Is Disaggregated From Parent.
     * 
     */
    @JsonProperty("isDisaggregatedFromParent")
    @JsonPropertyDescription("Is Disaggregated From Parent")
    private Boolean isDisaggregatedFromParent;
    /**
     * Funding Source.
     * Funding Source.
     * 
     */
    @JsonProperty("fundingSource")
    @JsonPropertyDescription("Funding Source")
    private FundingSource fundingSource;
    @JsonProperty("transactionIdentifierList")
    private List<BizTransactionTypeDefinition> transactionIdentifierList = new ArrayList<BizTransactionTypeDefinition>();
    @JsonIgnore
    private Map<String, Object> additionalProperties = new HashMap<String, Object>();

    /**
     * Event Date Time.
     * Event Date Time.
     * 
     */
    @JsonProperty("eventDateTime")
    public String getEventDateTime() {
        return eventDateTime;
    }

    /**
     * Event Date Time.
     * Event Date Time.
     * 
     */
    @JsonProperty("eventDateTime")
    public void setEventDateTime(String eventDateTime) {
        this.eventDateTime = eventDateTime;
    }

    public SomShippingEventTypeDefinition withEventDateTime(String eventDateTime) {
        this.eventDateTime = eventDateTime;
        return this;
    }

    /**
     * Is Drop Shipment.
     * Is Drop Shipment.
     * 
     */
    @JsonProperty("isDropShipment")
    public Boolean getIsDropShipment() {
        return isDropShipment;
    }

    /**
     * Is Drop Shipment.
     * Is Drop Shipment.
     * 
     */
    @JsonProperty("isDropShipment")
    public void setIsDropShipment(Boolean isDropShipment) {
        this.isDropShipment = isDropShipment;
    }

    public SomShippingEventTypeDefinition withIsDropShipment(Boolean isDropShipment) {
        this.isDropShipment = isDropShipment;
        return this;
    }

    @JsonProperty("orderItemList")
    public List<OrderItemTypeDefinition> getOrderItemList() {
        return orderItemList;
    }

    @JsonProperty("orderItemList")
    public void setOrderItemList(List<OrderItemTypeDefinition> orderItemList) {
        this.orderItemList = orderItemList;
    }

    public SomShippingEventTypeDefinition withOrderItemList(List<OrderItemTypeDefinition> orderItemList) {
        this.orderItemList = orderItemList;
        return this;
    }

    /**
     * Aggregation Inspection.
     * Aggregation Inspection.
     * 
     */
    @JsonProperty("aggregationInspection")
    public String getAggregationInspection() {
        return aggregationInspection;
    }

    /**
     * Aggregation Inspection.
     * Aggregation Inspection.
     * 
     */
    @JsonProperty("aggregationInspection")
    public void setAggregationInspection(String aggregationInspection) {
        this.aggregationInspection = aggregationInspection;
    }

    public SomShippingEventTypeDefinition withAggregationInspection(String aggregationInspection) {
        this.aggregationInspection = aggregationInspection;
        return this;
    }

    /**
     * contractType.
     * Contract Type.
     * 
     */
    @JsonProperty("contractType")
    public ContractType getContractType() {
        return contractType;
    }

    /**
     * contractType.
     * Contract Type.
     * 
     */
    @JsonProperty("contractType")
    public void setContractType(ContractType contractType) {
        this.contractType = contractType;
    }

    public SomShippingEventTypeDefinition withContractType(ContractType contractType) {
        this.contractType = contractType;
        return this;
    }

    /**
     * Exit Port.
     * Exit Port.
     * 
     */
    @JsonProperty("exitPort")
    public String getExitPort() {
        return exitPort;
    }

    /**
     * Exit Port.
     * Exit Port.
     * 
     */
    @JsonProperty("exitPort")
    public void setExitPort(String exitPort) {
        this.exitPort = exitPort;
    }

    public SomShippingEventTypeDefinition withExitPort(String exitPort) {
        this.exitPort = exitPort;
        return this;
    }

    /**
     * Delivery Inspection Date.
     * Delivery Inspection Date.
     * 
     */
    @JsonProperty("deliveryInspectionDate")
    public String getDeliveryInspectionDate() {
        return deliveryInspectionDate;
    }

    /**
     * Delivery Inspection Date.
     * Delivery Inspection Date.
     * 
     */
    @JsonProperty("deliveryInspectionDate")
    public void setDeliveryInspectionDate(String deliveryInspectionDate) {
        this.deliveryInspectionDate = deliveryInspectionDate;
    }

    public SomShippingEventTypeDefinition withDeliveryInspectionDate(String deliveryInspectionDate) {
        this.deliveryInspectionDate = deliveryInspectionDate;
        return this;
    }

    @JsonProperty("serialNumberList")
    public List<NamedSerialNumberListTypeDefinition> getSerialNumberList() {
        return serialNumberList;
    }

    @JsonProperty("serialNumberList")
    public void setSerialNumberList(List<NamedSerialNumberListTypeDefinition> serialNumberList) {
        this.serialNumberList = serialNumberList;
    }

    public SomShippingEventTypeDefinition withSerialNumberList(List<NamedSerialNumberListTypeDefinition> serialNumberList) {
        this.serialNumberList = serialNumberList;
        return this;
    }

    /**
     * Receiver Information Type Definition.
     * Receiver Information Type Definition.
     * 
     */
    @JsonProperty("receiverInformation")
    public ReceiverInformationTypeDefinition getReceiverInformation() {
        return receiverInformation;
    }

    /**
     * Receiver Information Type Definition.
     * Receiver Information Type Definition.
     * 
     */
    @JsonProperty("receiverInformation")
    public void setReceiverInformation(ReceiverInformationTypeDefinition receiverInformation) {
        this.receiverInformation = receiverInformation;
    }

    public SomShippingEventTypeDefinition withReceiverInformation(ReceiverInformationTypeDefinition receiverInformation) {
        this.receiverInformation = receiverInformation;
        return this;
    }

    /**
     * Transaction Time.
     * Transaction Time.
     * 
     */
    @JsonProperty("transactionTime")
    public String getTransactionTime() {
        return transactionTime;
    }

    /**
     * Transaction Time.
     * Transaction Time.
     * 
     */
    @JsonProperty("transactionTime")
    public void setTransactionTime(String transactionTime) {
        this.transactionTime = transactionTime;
    }

    public SomShippingEventTypeDefinition withTransactionTime(String transactionTime) {
        this.transactionTime = transactionTime;
        return this;
    }

    /**
     * Delivery Inspection Note.
     * Delivery Inspection Note.
     * 
     */
    @JsonProperty("deliveryInspectionNote")
    public String getDeliveryInspectionNote() {
        return deliveryInspectionNote;
    }

    /**
     * Delivery Inspection Note.
     * Delivery Inspection Note.
     * 
     */
    @JsonProperty("deliveryInspectionNote")
    public void setDeliveryInspectionNote(String deliveryInspectionNote) {
        this.deliveryInspectionNote = deliveryInspectionNote;
    }

    public SomShippingEventTypeDefinition withDeliveryInspectionNote(String deliveryInspectionNote) {
        this.deliveryInspectionNote = deliveryInspectionNote;
        return this;
    }

    /**
     * Shipment Type.
     * Shipment Type.
     * 
     */
    @JsonProperty("shipmentType")
    public ShipmentType getShipmentType() {
        return shipmentType;
    }

    /**
     * Shipment Type.
     * Shipment Type.
     * 
     */
    @JsonProperty("shipmentType")
    public void setShipmentType(ShipmentType shipmentType) {
        this.shipmentType = shipmentType;
    }

    public SomShippingEventTypeDefinition withShipmentType(ShipmentType shipmentType) {
        this.shipmentType = shipmentType;
        return this;
    }

    /**
     * Supply Type.
     * Supply Type.
     * 
     */
    @JsonProperty("supplyType")
    public SupplyType getSupplyType() {
        return supplyType;
    }

    /**
     * Supply Type.
     * Supply Type.
     * 
     */
    @JsonProperty("supplyType")
    public void setSupplyType(SupplyType supplyType) {
        this.supplyType = supplyType;
    }

    public SomShippingEventTypeDefinition withSupplyType(SupplyType supplyType) {
        this.supplyType = supplyType;
        return this;
    }

    /**
     * Is Delivery Complete.
     * Is Delivery Complete.
     * 
     */
    @JsonProperty("isDeliveryComplete")
    public Boolean getIsDeliveryComplete() {
        return isDeliveryComplete;
    }

    /**
     * Is Delivery Complete.
     * Is Delivery Complete.
     * 
     */
    @JsonProperty("isDeliveryComplete")
    public void setIsDeliveryComplete(Boolean isDeliveryComplete) {
        this.isDeliveryComplete = isDeliveryComplete;
    }

    public SomShippingEventTypeDefinition withIsDeliveryComplete(Boolean isDeliveryComplete) {
        this.isDeliveryComplete = isDeliveryComplete;
        return this;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("eventLocationInformation")
    public ComplianceLocationIdentifierTypeDefinition getEventLocationInformation() {
        return eventLocationInformation;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("eventLocationInformation")
    public void setEventLocationInformation(ComplianceLocationIdentifierTypeDefinition eventLocationInformation) {
        this.eventLocationInformation = eventLocationInformation;
    }

    public SomShippingEventTypeDefinition withEventLocationInformation(ComplianceLocationIdentifierTypeDefinition eventLocationInformation) {
        this.eventLocationInformation = eventLocationInformation;
        return this;
    }

    /**
     * Ship From Country Code.
     * Ship From Country Code.
     * 
     */
    @JsonProperty("shipFromCountryCode")
    public String getShipFromCountryCode() {
        return shipFromCountryCode;
    }

    /**
     * Ship From Country Code.
     * Ship From Country Code.
     * 
     */
    @JsonProperty("shipFromCountryCode")
    public void setShipFromCountryCode(String shipFromCountryCode) {
        this.shipFromCountryCode = shipFromCountryCode;
    }

    public SomShippingEventTypeDefinition withShipFromCountryCode(String shipFromCountryCode) {
        this.shipFromCountryCode = shipFromCountryCode;
        return this;
    }

    /**
     * Delivery Number.
     * Delivery Number.
     * 
     */
    @JsonProperty("deliveryNumber")
    public String getDeliveryNumber() {
        return deliveryNumber;
    }

    /**
     * Delivery Number.
     * Delivery Number.
     * 
     */
    @JsonProperty("deliveryNumber")
    public void setDeliveryNumber(String deliveryNumber) {
        this.deliveryNumber = deliveryNumber;
    }

    public SomShippingEventTypeDefinition withDeliveryNumber(String deliveryNumber) {
        this.deliveryNumber = deliveryNumber;
        return this;
    }

    /**
     * Is Corrected Shipment.
     * Is Corrected Shipment.
     * 
     */
    @JsonProperty("isCorrectedShipment")
    public Boolean getIsCorrectedShipment() {
        return isCorrectedShipment;
    }

    /**
     * Is Corrected Shipment.
     * Is Corrected Shipment.
     * 
     */
    @JsonProperty("isCorrectedShipment")
    public void setIsCorrectedShipment(Boolean isCorrectedShipment) {
        this.isCorrectedShipment = isCorrectedShipment;
    }

    public SomShippingEventTypeDefinition withIsCorrectedShipment(Boolean isCorrectedShipment) {
        this.isCorrectedShipment = isCorrectedShipment;
        return this;
    }

    /**
     * Event Time Zone Offset.
     * Event Time Zone Offset.
     * 
     */
    @JsonProperty("eventTimeZoneOffset")
    public String getEventTimeZoneOffset() {
        return eventTimeZoneOffset;
    }

    /**
     * Event Time Zone Offset.
     * Event Time Zone Offset.
     * 
     */
    @JsonProperty("eventTimeZoneOffset")
    public void setEventTimeZoneOffset(String eventTimeZoneOffset) {
        this.eventTimeZoneOffset = eventTimeZoneOffset;
    }

    public SomShippingEventTypeDefinition withEventTimeZoneOffset(String eventTimeZoneOffset) {
        this.eventTimeZoneOffset = eventTimeZoneOffset;
        return this;
    }

    @JsonProperty("carrierInformation")
    public List<CarrierInformationTypeDefinition> getCarrierInformation() {
        return carrierInformation;
    }

    @JsonProperty("carrierInformation")
    public void setCarrierInformation(List<CarrierInformationTypeDefinition> carrierInformation) {
        this.carrierInformation = carrierInformation;
    }

    public SomShippingEventTypeDefinition withCarrierInformation(List<CarrierInformationTypeDefinition> carrierInformation) {
        this.carrierInformation = carrierInformation;
        return this;
    }

    /**
     * Sales Distribution Type.
     * Sales Distribution Type.
     * 
     */
    @JsonProperty("salesDistributionType")
    public SalesDistributionType getSalesDistributionType() {
        return salesDistributionType;
    }

    /**
     * Sales Distribution Type.
     * Sales Distribution Type.
     * 
     */
    @JsonProperty("salesDistributionType")
    public void setSalesDistributionType(SalesDistributionType salesDistributionType) {
        this.salesDistributionType = salesDistributionType;
    }

    public SomShippingEventTypeDefinition withSalesDistributionType(SalesDistributionType salesDistributionType) {
        this.salesDistributionType = salesDistributionType;
        return this;
    }

    /**
     * Comments.
     * Comments.
     * 
     */
    @JsonProperty("comments")
    public String getComments() {
        return comments;
    }

    /**
     * Comments.
     * Comments.
     * 
     */
    @JsonProperty("comments")
    public void setComments(String comments) {
        this.comments = comments;
    }

    public SomShippingEventTypeDefinition withComments(String comments) {
        this.comments = comments;
        return this;
    }

    /**
     * Sender Information Type Definition.
     * Sender Information Type Definition.
     * 
     */
    @JsonProperty("senderInformation")
    public SenderInformationTypeDefinition getSenderInformation() {
        return senderInformation;
    }

    /**
     * Sender Information Type Definition.
     * Sender Information Type Definition.
     * 
     */
    @JsonProperty("senderInformation")
    public void setSenderInformation(SenderInformationTypeDefinition senderInformation) {
        this.senderInformation = senderInformation;
    }

    public SomShippingEventTypeDefinition withSenderInformation(SenderInformationTypeDefinition senderInformation) {
        this.senderInformation = senderInformation;
        return this;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("plantLocationInformation")
    public ComplianceLocationIdentifierTypeDefinition getPlantLocationInformation() {
        return plantLocationInformation;
    }

    /**
     * Compliance Location Identifier Type Definition.
     * Compliance Location Identifier Type Definition.
     * 
     */
    @JsonProperty("plantLocationInformation")
    public void setPlantLocationInformation(ComplianceLocationIdentifierTypeDefinition plantLocationInformation) {
        this.plantLocationInformation = plantLocationInformation;
    }

    public SomShippingEventTypeDefinition withPlantLocationInformation(ComplianceLocationIdentifierTypeDefinition plantLocationInformation) {
        this.plantLocationInformation = plantLocationInformation;
        return this;
    }

    /**
     * Portal Access Code.
     * Portal Access Code.
     * 
     */
    @JsonProperty("portalAccessCode")
    public String getPortalAccessCode() {
        return portalAccessCode;
    }

    /**
     * Portal Access Code.
     * Portal Access Code.
     * 
     */
    @JsonProperty("portalAccessCode")
    public void setPortalAccessCode(String portalAccessCode) {
        this.portalAccessCode = portalAccessCode;
    }

    public SomShippingEventTypeDefinition withPortalAccessCode(String portalAccessCode) {
        this.portalAccessCode = portalAccessCode;
        return this;
    }

    /**
     * Direct Purchase Type Definition.
     * Direct Purchase Type Definition.
     * 
     */
    @JsonProperty("directPurchase")
    public DirectPurchaseTypeDefinition getDirectPurchase() {
        return directPurchase;
    }

    /**
     * Direct Purchase Type Definition.
     * Direct Purchase Type Definition.
     * 
     */
    @JsonProperty("directPurchase")
    public void setDirectPurchase(DirectPurchaseTypeDefinition directPurchase) {
        this.directPurchase = directPurchase;
    }

    public SomShippingEventTypeDefinition withDirectPurchase(DirectPurchaseTypeDefinition directPurchase) {
        this.directPurchase = directPurchase;
        return this;
    }

    /**
     * Contract Number.
     * Contract Number.
     * 
     */
    @JsonProperty("contractNumber")
    public String getContractNumber() {
        return contractNumber;
    }

    /**
     * Contract Number.
     * Contract Number.
     * 
     */
    @JsonProperty("contractNumber")
    public void setContractNumber(String contractNumber) {
        this.contractNumber = contractNumber;
    }

    public SomShippingEventTypeDefinition withContractNumber(String contractNumber) {
        this.contractNumber = contractNumber;
        return this;
    }

    /**
     * Transaction Date.
     * Transaction Date.
     * 
     */
    @JsonProperty("transactionDate")
    public String getTransactionDate() {
        return transactionDate;
    }

    /**
     * Transaction Date.
     * Transaction Date.
     * 
     */
    @JsonProperty("transactionDate")
    public void setTransactionDate(String transactionDate) {
        this.transactionDate = transactionDate;
    }

    public SomShippingEventTypeDefinition withTransactionDate(String transactionDate) {
        this.transactionDate = transactionDate;
        return this;
    }

    /**
     * Delivery Inspection.
     * Delivery Inspection.
     * 
     */
    @JsonProperty("deliveryInspection")
    public String getDeliveryInspection() {
        return deliveryInspection;
    }

    /**
     * Delivery Inspection.
     * Delivery Inspection.
     * 
     */
    @JsonProperty("deliveryInspection")
    public void setDeliveryInspection(String deliveryInspection) {
        this.deliveryInspection = deliveryInspection;
    }

    public SomShippingEventTypeDefinition withDeliveryInspection(String deliveryInspection) {
        this.deliveryInspection = deliveryInspection;
        return this;
    }

    /**
     * Received Direct Purchase Type Definition.
     * Received Direct Purchase Type Definition.
     * 
     */
    @JsonProperty("receivedDirectPurchaseFromPreviousWholesaleDistributor")
    public ReceivedDirectPurchaseTypeDefinition getReceivedDirectPurchaseFromPreviousWholesaleDistributor() {
        return receivedDirectPurchaseFromPreviousWholesaleDistributor;
    }

    /**
     * Received Direct Purchase Type Definition.
     * Received Direct Purchase Type Definition.
     * 
     */
    @JsonProperty("receivedDirectPurchaseFromPreviousWholesaleDistributor")
    public void setReceivedDirectPurchaseFromPreviousWholesaleDistributor(ReceivedDirectPurchaseTypeDefinition receivedDirectPurchaseFromPreviousWholesaleDistributor) {
        this.receivedDirectPurchaseFromPreviousWholesaleDistributor = receivedDirectPurchaseFromPreviousWholesaleDistributor;
    }

    public SomShippingEventTypeDefinition withReceivedDirectPurchaseFromPreviousWholesaleDistributor(ReceivedDirectPurchaseTypeDefinition receivedDirectPurchaseFromPreviousWholesaleDistributor) {
        this.receivedDirectPurchaseFromPreviousWholesaleDistributor = receivedDirectPurchaseFromPreviousWholesaleDistributor;
        return this;
    }

    /**
     * Warehouse Operator Name.
     * Warehouse Operator Name.
     * 
     */
    @JsonProperty("warehouseOperatorName")
    public String getWarehouseOperatorName() {
        return warehouseOperatorName;
    }

    /**
     * Warehouse Operator Name.
     * Warehouse Operator Name.
     * 
     */
    @JsonProperty("warehouseOperatorName")
    public void setWarehouseOperatorName(String warehouseOperatorName) {
        this.warehouseOperatorName = warehouseOperatorName;
    }

    public SomShippingEventTypeDefinition withWarehouseOperatorName(String warehouseOperatorName) {
        this.warehouseOperatorName = warehouseOperatorName;
        return this;
    }

    /**
     * Original Delivery Number.
     * Original Delivery Number.
     * 
     */
    @JsonProperty("originalDeliveryNumber")
    public String getOriginalDeliveryNumber() {
        return originalDeliveryNumber;
    }

    /**
     * Original Delivery Number.
     * Original Delivery Number.
     * 
     */
    @JsonProperty("originalDeliveryNumber")
    public void setOriginalDeliveryNumber(String originalDeliveryNumber) {
        this.originalDeliveryNumber = originalDeliveryNumber;
    }

    public SomShippingEventTypeDefinition withOriginalDeliveryNumber(String originalDeliveryNumber) {
        this.originalDeliveryNumber = originalDeliveryNumber;
        return this;
    }

    /**
     * Remove From Circulation.
     * Remove From Circulation.
     * 
     */
    @JsonProperty("removeFromCirculation")
    public String getRemoveFromCirculation() {
        return removeFromCirculation;
    }

    /**
     * Remove From Circulation.
     * Remove From Circulation.
     * 
     */
    @JsonProperty("removeFromCirculation")
    public void setRemoveFromCirculation(String removeFromCirculation) {
        this.removeFromCirculation = removeFromCirculation;
    }

    public SomShippingEventTypeDefinition withRemoveFromCirculation(String removeFromCirculation) {
        this.removeFromCirculation = removeFromCirculation;
        return this;
    }

    /**
     * Ship To Country Code.
     * Ship To Country Code.
     * 
     */
    @JsonProperty("shipToCountryCode")
    public String getShipToCountryCode() {
        return shipToCountryCode;
    }

    /**
     * Ship To Country Code.
     * Ship To Country Code.
     * 
     */
    @JsonProperty("shipToCountryCode")
    public void setShipToCountryCode(String shipToCountryCode) {
        this.shipToCountryCode = shipToCountryCode;
    }

    public SomShippingEventTypeDefinition withShipToCountryCode(String shipToCountryCode) {
        this.shipToCountryCode = shipToCountryCode;
        return this;
    }

    /**
     * Entry Port.
     * Entry Port.
     * 
     */
    @JsonProperty("entryPort")
    public String getEntryPort() {
        return entryPort;
    }

    /**
     * Entry Port.
     * Entry Port.
     * 
     */
    @JsonProperty("entryPort")
    public void setEntryPort(String entryPort) {
        this.entryPort = entryPort;
    }

    public SomShippingEventTypeDefinition withEntryPort(String entryPort) {
        this.entryPort = entryPort;
        return this;
    }

    /**
     * Delivery Sub Type.
     * Delivery Sub Type.
     * 
     */
    @JsonProperty("deliverySubType")
    public String getDeliverySubType() {
        return deliverySubType;
    }

    /**
     * Delivery Sub Type.
     * Delivery Sub Type.
     * 
     */
    @JsonProperty("deliverySubType")
    public void setDeliverySubType(String deliverySubType) {
        this.deliverySubType = deliverySubType;
    }

    public SomShippingEventTypeDefinition withDeliverySubType(String deliverySubType) {
        this.deliverySubType = deliverySubType;
        return this;
    }

    /**
     * Is Disaggregated From Parent.
     * Is Disaggregated From Parent.
     * 
     */
    @JsonProperty("isDisaggregatedFromParent")
    public Boolean getIsDisaggregatedFromParent() {
        return isDisaggregatedFromParent;
    }

    /**
     * Is Disaggregated From Parent.
     * Is Disaggregated From Parent.
     * 
     */
    @JsonProperty("isDisaggregatedFromParent")
    public void setIsDisaggregatedFromParent(Boolean isDisaggregatedFromParent) {
        this.isDisaggregatedFromParent = isDisaggregatedFromParent;
    }

    public SomShippingEventTypeDefinition withIsDisaggregatedFromParent(Boolean isDisaggregatedFromParent) {
        this.isDisaggregatedFromParent = isDisaggregatedFromParent;
        return this;
    }

    /**
     * Funding Source.
     * Funding Source.
     * 
     */
    @JsonProperty("fundingSource")
    public FundingSource getFundingSource() {
        return fundingSource;
    }

    /**
     * Funding Source.
     * Funding Source.
     * 
     */
    @JsonProperty("fundingSource")
    public void setFundingSource(FundingSource fundingSource) {
        this.fundingSource = fundingSource;
    }

    public SomShippingEventTypeDefinition withFundingSource(FundingSource fundingSource) {
        this.fundingSource = fundingSource;
        return this;
    }

    @JsonProperty("transactionIdentifierList")
    public List<BizTransactionTypeDefinition> getTransactionIdentifierList() {
        return transactionIdentifierList;
    }

    @JsonProperty("transactionIdentifierList")
    public void setTransactionIdentifierList(List<BizTransactionTypeDefinition> transactionIdentifierList) {
        this.transactionIdentifierList = transactionIdentifierList;
    }

    public SomShippingEventTypeDefinition withTransactionIdentifierList(List<BizTransactionTypeDefinition> transactionIdentifierList) {
        this.transactionIdentifierList = transactionIdentifierList;
        return this;
    }

    @JsonAnyGetter
    public Map<String, Object> getAdditionalProperties() {
        return this.additionalProperties;
    }

    @JsonAnySetter
    public void setAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
    }

    public SomShippingEventTypeDefinition withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(SomShippingEventTypeDefinition.class.getName()).append('@').append(Integer.toHexString(System.identityHashCode(this))).append('[');
        sb.append("eventDateTime");
        sb.append('=');
        sb.append(((this.eventDateTime == null)?"<null>":this.eventDateTime));
        sb.append(',');
        sb.append("isDropShipment");
        sb.append('=');
        sb.append(((this.isDropShipment == null)?"<null>":this.isDropShipment));
        sb.append(',');
        sb.append("orderItemList");
        sb.append('=');
        sb.append(((this.orderItemList == null)?"<null>":this.orderItemList));
        sb.append(',');
        sb.append("aggregationInspection");
        sb.append('=');
        sb.append(((this.aggregationInspection == null)?"<null>":this.aggregationInspection));
        sb.append(',');
        sb.append("contractType");
        sb.append('=');
        sb.append(((this.contractType == null)?"<null>":this.contractType));
        sb.append(',');
        sb.append("exitPort");
        sb.append('=');
        sb.append(((this.exitPort == null)?"<null>":this.exitPort));
        sb.append(',');
        sb.append("deliveryInspectionDate");
        sb.append('=');
        sb.append(((this.deliveryInspectionDate == null)?"<null>":this.deliveryInspectionDate));
        sb.append(',');
        sb.append("serialNumberList");
        sb.append('=');
        sb.append(((this.serialNumberList == null)?"<null>":this.serialNumberList));
        sb.append(',');
        sb.append("receiverInformation");
        sb.append('=');
        sb.append(((this.receiverInformation == null)?"<null>":this.receiverInformation));
        sb.append(',');
        sb.append("transactionTime");
        sb.append('=');
        sb.append(((this.transactionTime == null)?"<null>":this.transactionTime));
        sb.append(',');
        sb.append("deliveryInspectionNote");
        sb.append('=');
        sb.append(((this.deliveryInspectionNote == null)?"<null>":this.deliveryInspectionNote));
        sb.append(',');
        sb.append("shipmentType");
        sb.append('=');
        sb.append(((this.shipmentType == null)?"<null>":this.shipmentType));
        sb.append(',');
        sb.append("supplyType");
        sb.append('=');
        sb.append(((this.supplyType == null)?"<null>":this.supplyType));
        sb.append(',');
        sb.append("isDeliveryComplete");
        sb.append('=');
        sb.append(((this.isDeliveryComplete == null)?"<null>":this.isDeliveryComplete));
        sb.append(',');
        sb.append("eventLocationInformation");
        sb.append('=');
        sb.append(((this.eventLocationInformation == null)?"<null>":this.eventLocationInformation));
        sb.append(',');
        sb.append("shipFromCountryCode");
        sb.append('=');
        sb.append(((this.shipFromCountryCode == null)?"<null>":this.shipFromCountryCode));
        sb.append(',');
        sb.append("deliveryNumber");
        sb.append('=');
        sb.append(((this.deliveryNumber == null)?"<null>":this.deliveryNumber));
        sb.append(',');
        sb.append("isCorrectedShipment");
        sb.append('=');
        sb.append(((this.isCorrectedShipment == null)?"<null>":this.isCorrectedShipment));
        sb.append(',');
        sb.append("eventTimeZoneOffset");
        sb.append('=');
        sb.append(((this.eventTimeZoneOffset == null)?"<null>":this.eventTimeZoneOffset));
        sb.append(',');
        sb.append("carrierInformation");
        sb.append('=');
        sb.append(((this.carrierInformation == null)?"<null>":this.carrierInformation));
        sb.append(',');
        sb.append("salesDistributionType");
        sb.append('=');
        sb.append(((this.salesDistributionType == null)?"<null>":this.salesDistributionType));
        sb.append(',');
        sb.append("comments");
        sb.append('=');
        sb.append(((this.comments == null)?"<null>":this.comments));
        sb.append(',');
        sb.append("senderInformation");
        sb.append('=');
        sb.append(((this.senderInformation == null)?"<null>":this.senderInformation));
        sb.append(',');
        sb.append("plantLocationInformation");
        sb.append('=');
        sb.append(((this.plantLocationInformation == null)?"<null>":this.plantLocationInformation));
        sb.append(',');
        sb.append("portalAccessCode");
        sb.append('=');
        sb.append(((this.portalAccessCode == null)?"<null>":this.portalAccessCode));
        sb.append(',');
        sb.append("directPurchase");
        sb.append('=');
        sb.append(((this.directPurchase == null)?"<null>":this.directPurchase));
        sb.append(',');
        sb.append("contractNumber");
        sb.append('=');
        sb.append(((this.contractNumber == null)?"<null>":this.contractNumber));
        sb.append(',');
        sb.append("transactionDate");
        sb.append('=');
        sb.append(((this.transactionDate == null)?"<null>":this.transactionDate));
        sb.append(',');
        sb.append("deliveryInspection");
        sb.append('=');
        sb.append(((this.deliveryInspection == null)?"<null>":this.deliveryInspection));
        sb.append(',');
        sb.append("receivedDirectPurchaseFromPreviousWholesaleDistributor");
        sb.append('=');
        sb.append(((this.receivedDirectPurchaseFromPreviousWholesaleDistributor == null)?"<null>":this.receivedDirectPurchaseFromPreviousWholesaleDistributor));
        sb.append(',');
        sb.append("warehouseOperatorName");
        sb.append('=');
        sb.append(((this.warehouseOperatorName == null)?"<null>":this.warehouseOperatorName));
        sb.append(',');
        sb.append("originalDeliveryNumber");
        sb.append('=');
        sb.append(((this.originalDeliveryNumber == null)?"<null>":this.originalDeliveryNumber));
        sb.append(',');
        sb.append("removeFromCirculation");
        sb.append('=');
        sb.append(((this.removeFromCirculation == null)?"<null>":this.removeFromCirculation));
        sb.append(',');
        sb.append("shipToCountryCode");
        sb.append('=');
        sb.append(((this.shipToCountryCode == null)?"<null>":this.shipToCountryCode));
        sb.append(',');
        sb.append("entryPort");
        sb.append('=');
        sb.append(((this.entryPort == null)?"<null>":this.entryPort));
        sb.append(',');
        sb.append("deliverySubType");
        sb.append('=');
        sb.append(((this.deliverySubType == null)?"<null>":this.deliverySubType));
        sb.append(',');
        sb.append("isDisaggregatedFromParent");
        sb.append('=');
        sb.append(((this.isDisaggregatedFromParent == null)?"<null>":this.isDisaggregatedFromParent));
        sb.append(',');
        sb.append("fundingSource");
        sb.append('=');
        sb.append(((this.fundingSource == null)?"<null>":this.fundingSource));
        sb.append(',');
        sb.append("transactionIdentifierList");
        sb.append('=');
        sb.append(((this.transactionIdentifierList == null)?"<null>":this.transactionIdentifierList));
        sb.append(',');
        sb.append("additionalProperties");
        sb.append('=');
        sb.append(((this.additionalProperties == null)?"<null>":this.additionalProperties));
        sb.append(',');
        if (sb.charAt((sb.length()- 1)) == ',') {
            sb.setCharAt((sb.length()- 1), ']');
        } else {
            sb.append(']');
        }
        return sb.toString();
    }

    @Override
    public int hashCode() {
        int result = 1;
        result = ((result* 31)+((this.eventDateTime == null)? 0 :this.eventDateTime.hashCode()));
        result = ((result* 31)+((this.isDropShipment == null)? 0 :this.isDropShipment.hashCode()));
        result = ((result* 31)+((this.orderItemList == null)? 0 :this.orderItemList.hashCode()));
        result = ((result* 31)+((this.aggregationInspection == null)? 0 :this.aggregationInspection.hashCode()));
        result = ((result* 31)+((this.contractType == null)? 0 :this.contractType.hashCode()));
        result = ((result* 31)+((this.exitPort == null)? 0 :this.exitPort.hashCode()));
        result = ((result* 31)+((this.deliveryInspectionDate == null)? 0 :this.deliveryInspectionDate.hashCode()));
        result = ((result* 31)+((this.serialNumberList == null)? 0 :this.serialNumberList.hashCode()));
        result = ((result* 31)+((this.receiverInformation == null)? 0 :this.receiverInformation.hashCode()));
        result = ((result* 31)+((this.transactionTime == null)? 0 :this.transactionTime.hashCode()));
        result = ((result* 31)+((this.deliveryInspectionNote == null)? 0 :this.deliveryInspectionNote.hashCode()));
        result = ((result* 31)+((this.shipmentType == null)? 0 :this.shipmentType.hashCode()));
        result = ((result* 31)+((this.supplyType == null)? 0 :this.supplyType.hashCode()));
        result = ((result* 31)+((this.isDeliveryComplete == null)? 0 :this.isDeliveryComplete.hashCode()));
        result = ((result* 31)+((this.eventLocationInformation == null)? 0 :this.eventLocationInformation.hashCode()));
        result = ((result* 31)+((this.shipFromCountryCode == null)? 0 :this.shipFromCountryCode.hashCode()));
        result = ((result* 31)+((this.deliveryNumber == null)? 0 :this.deliveryNumber.hashCode()));
        result = ((result* 31)+((this.isCorrectedShipment == null)? 0 :this.isCorrectedShipment.hashCode()));
        result = ((result* 31)+((this.eventTimeZoneOffset == null)? 0 :this.eventTimeZoneOffset.hashCode()));
        result = ((result* 31)+((this.carrierInformation == null)? 0 :this.carrierInformation.hashCode()));
        result = ((result* 31)+((this.salesDistributionType == null)? 0 :this.salesDistributionType.hashCode()));
        result = ((result* 31)+((this.comments == null)? 0 :this.comments.hashCode()));
        result = ((result* 31)+((this.senderInformation == null)? 0 :this.senderInformation.hashCode()));
        result = ((result* 31)+((this.plantLocationInformation == null)? 0 :this.plantLocationInformation.hashCode()));
        result = ((result* 31)+((this.portalAccessCode == null)? 0 :this.portalAccessCode.hashCode()));
        result = ((result* 31)+((this.directPurchase == null)? 0 :this.directPurchase.hashCode()));
        result = ((result* 31)+((this.contractNumber == null)? 0 :this.contractNumber.hashCode()));
        result = ((result* 31)+((this.transactionDate == null)? 0 :this.transactionDate.hashCode()));
        result = ((result* 31)+((this.deliveryInspection == null)? 0 :this.deliveryInspection.hashCode()));
        result = ((result* 31)+((this.receivedDirectPurchaseFromPreviousWholesaleDistributor == null)? 0 :this.receivedDirectPurchaseFromPreviousWholesaleDistributor.hashCode()));
        result = ((result* 31)+((this.warehouseOperatorName == null)? 0 :this.warehouseOperatorName.hashCode()));
        result = ((result* 31)+((this.originalDeliveryNumber == null)? 0 :this.originalDeliveryNumber.hashCode()));
        result = ((result* 31)+((this.removeFromCirculation == null)? 0 :this.removeFromCirculation.hashCode()));
        result = ((result* 31)+((this.shipToCountryCode == null)? 0 :this.shipToCountryCode.hashCode()));
        result = ((result* 31)+((this.entryPort == null)? 0 :this.entryPort.hashCode()));
        result = ((result* 31)+((this.deliverySubType == null)? 0 :this.deliverySubType.hashCode()));
        result = ((result* 31)+((this.isDisaggregatedFromParent == null)? 0 :this.isDisaggregatedFromParent.hashCode()));
        result = ((result* 31)+((this.additionalProperties == null)? 0 :this.additionalProperties.hashCode()));
        result = ((result* 31)+((this.fundingSource == null)? 0 :this.fundingSource.hashCode()));
        result = ((result* 31)+((this.transactionIdentifierList == null)? 0 :this.transactionIdentifierList.hashCode()));
        return result;
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof SomShippingEventTypeDefinition) == false) {
            return false;
        }
        SomShippingEventTypeDefinition rhs = ((SomShippingEventTypeDefinition) other);
        return (((((((((((((((((((((((((((((((((((((((((this.eventDateTime == rhs.eventDateTime)||((this.eventDateTime!= null)&&this.eventDateTime.equals(rhs.eventDateTime)))&&((this.isDropShipment == rhs.isDropShipment)||((this.isDropShipment!= null)&&this.isDropShipment.equals(rhs.isDropShipment))))&&((this.orderItemList == rhs.orderItemList)||((this.orderItemList!= null)&&this.orderItemList.equals(rhs.orderItemList))))&&((this.aggregationInspection == rhs.aggregationInspection)||((this.aggregationInspection!= null)&&this.aggregationInspection.equals(rhs.aggregationInspection))))&&((this.contractType == rhs.contractType)||((this.contractType!= null)&&this.contractType.equals(rhs.contractType))))&&((this.exitPort == rhs.exitPort)||((this.exitPort!= null)&&this.exitPort.equals(rhs.exitPort))))&&((this.deliveryInspectionDate == rhs.deliveryInspectionDate)||((this.deliveryInspectionDate!= null)&&this.deliveryInspectionDate.equals(rhs.deliveryInspectionDate))))&&((this.serialNumberList == rhs.serialNumberList)||((this.serialNumberList!= null)&&this.serialNumberList.equals(rhs.serialNumberList))))&&((this.receiverInformation == rhs.receiverInformation)||((this.receiverInformation!= null)&&this.receiverInformation.equals(rhs.receiverInformation))))&&((this.transactionTime == rhs.transactionTime)||((this.transactionTime!= null)&&this.transactionTime.equals(rhs.transactionTime))))&&((this.deliveryInspectionNote == rhs.deliveryInspectionNote)||((this.deliveryInspectionNote!= null)&&this.deliveryInspectionNote.equals(rhs.deliveryInspectionNote))))&&((this.shipmentType == rhs.shipmentType)||((this.shipmentType!= null)&&this.shipmentType.equals(rhs.shipmentType))))&&((this.supplyType == rhs.supplyType)||((this.supplyType!= null)&&this.supplyType.equals(rhs.supplyType))))&&((this.isDeliveryComplete == rhs.isDeliveryComplete)||((this.isDeliveryComplete!= null)&&this.isDeliveryComplete.equals(rhs.isDeliveryComplete))))&&((this.eventLocationInformation == rhs.eventLocationInformation)||((this.eventLocationInformation!= null)&&this.eventLocationInformation.equals(rhs.eventLocationInformation))))&&((this.shipFromCountryCode == rhs.shipFromCountryCode)||((this.shipFromCountryCode!= null)&&this.shipFromCountryCode.equals(rhs.shipFromCountryCode))))&&((this.deliveryNumber == rhs.deliveryNumber)||((this.deliveryNumber!= null)&&this.deliveryNumber.equals(rhs.deliveryNumber))))&&((this.isCorrectedShipment == rhs.isCorrectedShipment)||((this.isCorrectedShipment!= null)&&this.isCorrectedShipment.equals(rhs.isCorrectedShipment))))&&((this.eventTimeZoneOffset == rhs.eventTimeZoneOffset)||((this.eventTimeZoneOffset!= null)&&this.eventTimeZoneOffset.equals(rhs.eventTimeZoneOffset))))&&((this.carrierInformation == rhs.carrierInformation)||((this.carrierInformation!= null)&&this.carrierInformation.equals(rhs.carrierInformation))))&&((this.salesDistributionType == rhs.salesDistributionType)||((this.salesDistributionType!= null)&&this.salesDistributionType.equals(rhs.salesDistributionType))))&&((this.comments == rhs.comments)||((this.comments!= null)&&this.comments.equals(rhs.comments))))&&((this.senderInformation == rhs.senderInformation)||((this.senderInformation!= null)&&this.senderInformation.equals(rhs.senderInformation))))&&((this.plantLocationInformation == rhs.plantLocationInformation)||((this.plantLocationInformation!= null)&&this.plantLocationInformation.equals(rhs.plantLocationInformation))))&&((this.portalAccessCode == rhs.portalAccessCode)||((this.portalAccessCode!= null)&&this.portalAccessCode.equals(rhs.portalAccessCode))))&&((this.directPurchase == rhs.directPurchase)||((this.directPurchase!= null)&&this.directPurchase.equals(rhs.directPurchase))))&&((this.contractNumber == rhs.contractNumber)||((this.contractNumber!= null)&&this.contractNumber.equals(rhs.contractNumber))))&&((this.transactionDate == rhs.transactionDate)||((this.transactionDate!= null)&&this.transactionDate.equals(rhs.transactionDate))))&&((this.deliveryInspection == rhs.deliveryInspection)||((this.deliveryInspection!= null)&&this.deliveryInspection.equals(rhs.deliveryInspection))))&&((this.receivedDirectPurchaseFromPreviousWholesaleDistributor == rhs.receivedDirectPurchaseFromPreviousWholesaleDistributor)||((this.receivedDirectPurchaseFromPreviousWholesaleDistributor!= null)&&this.receivedDirectPurchaseFromPreviousWholesaleDistributor.equals(rhs.receivedDirectPurchaseFromPreviousWholesaleDistributor))))&&((this.warehouseOperatorName == rhs.warehouseOperatorName)||((this.warehouseOperatorName!= null)&&this.warehouseOperatorName.equals(rhs.warehouseOperatorName))))&&((this.originalDeliveryNumber == rhs.originalDeliveryNumber)||((this.originalDeliveryNumber!= null)&&this.originalDeliveryNumber.equals(rhs.originalDeliveryNumber))))&&((this.removeFromCirculation == rhs.removeFromCirculation)||((this.removeFromCirculation!= null)&&this.removeFromCirculation.equals(rhs.removeFromCirculation))))&&((this.shipToCountryCode == rhs.shipToCountryCode)||((this.shipToCountryCode!= null)&&this.shipToCountryCode.equals(rhs.shipToCountryCode))))&&((this.entryPort == rhs.entryPort)||((this.entryPort!= null)&&this.entryPort.equals(rhs.entryPort))))&&((this.deliverySubType == rhs.deliverySubType)||((this.deliverySubType!= null)&&this.deliverySubType.equals(rhs.deliverySubType))))&&((this.isDisaggregatedFromParent == rhs.isDisaggregatedFromParent)||((this.isDisaggregatedFromParent!= null)&&this.isDisaggregatedFromParent.equals(rhs.isDisaggregatedFromParent))))&&((this.additionalProperties == rhs.additionalProperties)||((this.additionalProperties!= null)&&this.additionalProperties.equals(rhs.additionalProperties))))&&((this.fundingSource == rhs.fundingSource)||((this.fundingSource!= null)&&this.fundingSource.equals(rhs.fundingSource))))&&((this.transactionIdentifierList == rhs.transactionIdentifierList)||((this.transactionIdentifierList!= null)&&this.transactionIdentifierList.equals(rhs.transactionIdentifierList))));
    }


    /**
     * contractType.
     * Contract Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum ContractType {

        AGENCYSALESAGREEMENT("AGENCYSALESAGREEMENT"),
        COMMISSIONSALESAGREEMENT("COMMISSIONSALESAGREEMENT"),
        COMPETITIVEBID("COMPETITIVEBID"),
        CONSIGNMENTAGREEMENT("CONSIGNMENTAGREEMENT"),
        GOVERNMENTCONTRACT("GOVERNMENTCONTRACT"),
        PRIVATECONTRACT("PRIVATECONTRACT");
        private final String value;
        private final static Map<String, ContractType> CONSTANTS = new HashMap<String, ContractType>();

        static {
            for (ContractType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        ContractType(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return this.value;
        }

        @JsonValue
        public String value() {
            return this.value;
        }

        @JsonCreator
        public static ContractType fromValue(String value) {
            ContractType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }


    /**
     * Funding Source.
     * Funding Source.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum FundingSource {

        OWNFUNDS("OWNFUNDS"),
        FEDERALBUDGETFUNDS("FEDERALBUDGETFUNDS"),
        REGIONALBUDGETFUNDS("REGIONALBUDGETFUNDS"),
        MIXEDBUDGETFUNDS("MIXEDBUDGETFUNDS"),
        EXTRABUDGETFUNDS("EXTRABUDGETFUNDS");
        private final String value;
        private final static Map<String, FundingSource> CONSTANTS = new HashMap<String, FundingSource>();

        static {
            for (FundingSource c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        FundingSource(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return this.value;
        }

        @JsonValue
        public String value() {
            return this.value;
        }

        @JsonCreator
        public static FundingSource fromValue(String value) {
            FundingSource constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }


    /**
     * Sales Distribution Type.
     * Sales Distribution Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum SalesDistributionType {

        INCOUNTRYPURCHASE("INCOUNTRYPURCHASE"),
        IMPORTPURCHASE("IMPORTPURCHASE"),
        INCOUNTRYTRANSFER("INCOUNTRYTRANSFER"),
        IMPORTTRANSFER("IMPORTTRANSFER"),
        INCOUNTRYRETURN("INCOUNTRYRETURN"),
        IMPORTRETURN("IMPORTRETURN"),
        UNKNOWN("UNKNOWN"),
        INCOUNTRYSALE("INCOUNTRYSALE"),
        EXPORTSALE("EXPORTSALE"),
        EXPORTTRANSFER("EXPORTTRANSFER"),
        EXPORTRETURN("EXPORTRETURN");
        private final String value;
        private final static Map<String, SalesDistributionType> CONSTANTS = new HashMap<String, SalesDistributionType>();

        static {
            for (SalesDistributionType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        SalesDistributionType(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return this.value;
        }

        @JsonValue
        public String value() {
            return this.value;
        }

        @JsonCreator
        public static SalesDistributionType fromValue(String value) {
            SalesDistributionType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }


    /**
     * Shipment Type.
     * Shipment Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum ShipmentType {

        SALE("SALE"),
        DONATION("DONATION"),
        SAMPLEDISTRIBUTION("SAMPLEDISTRIBUTION"),
        TRANSFER("TRANSFER"),
        RETURN("RETURN"),
        UNKNOWN("UNKNOWN"),
        COLLECTION("COLLECTION");
        private final String value;
        private final static Map<String, ShipmentType> CONSTANTS = new HashMap<String, ShipmentType>();

        static {
            for (ShipmentType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        ShipmentType(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return this.value;
        }

        @JsonValue
        public String value() {
            return this.value;
        }

        @JsonCreator
        public static ShipmentType fromValue(String value) {
            ShipmentType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }


    /**
     * Supply Type.
     * Supply Type.
     * 
     */
    @Generated("jsonschema2pojo")
    public enum SupplyType {

        CIVIL_PROTECTION("CIVIL_PROTECTION"),
        DENTAL_PRACTITIONER("DENTAL_PRACTITIONER"),
        EMERGENCY("EMERGENCY"),
        EMERGENCY_MEDICAL_PRACTITIONER("EMERGENCY_MEDICAL_PRACTITIONER"),
        EXPORT("EXPORT"),
        FREE_SAMPLE("FREE_SAMPLE"),
        MEDICAL_CARE_FACILITY("MEDICAL_CARE_FACILITY"),
        MEDICAL_PRACTITIONER("MEDICAL_PRACTITIONER"),
        MILITARY("MILITARY"),
        OPTICAL_PRACTITIONER("OPTICAL_PRACTITIONER"),
        PATIENT("PATIENT"),
        PRISON("PRISON"),
        SCHOOL("SCHOOL"),
        SPECIAL_MEDICAL_CARE_FACILITY("SPECIAL_MEDICAL_CARE_FACILITY"),
        UNIVERSITY_RESEARCH_INSTITUTION("UNIVERSITY_RESEARCH_INSTITUTION"),
        VETERINARY("VETERINARY"),
        UNKNOWN("UNKNOWN"),
        COLLECTION("COLLECTION"),
        PROVIDER_DISTRIBUTION("PROVIDER_DISTRIBUTION"),
        SAFETY_LIFE_RESERVES_DISTRIBUTION("SAFETY_LIFE_RESERVES_DISTRIBUTION"),
        AGENCY_ORDERED_DESTRUCTION_DISTRIBUTION("AGENCY_ORDERED_DESTRUCTION_DISTRIBUTION"),
        COURT_ORDERED_DESTRUCTION_DISTRIBUTION("COURT_ORDERED_DESTRUCTION_DISTRIBUTION"),
        DESTRUCTION_DISTRIBUTION("DESTRUCTION_DISTRIBUTION"),
        REEXPORT_EMBARGO_DISTRIBUTION("REEXPORT_EMBARGO_DISTRIBUTION"),
        REEXPORT_SANCTIONS_DISTRIBUTION("REEXPORT_SANCTIONS_DISTRIBUTION"),
        AGENCYORDEREDDESTRUCTIONDISTRIBUTION("AGENCYORDEREDDESTRUCTIONDISTRIBUTION"),
        CIVILPROTECTIONEMERGENCYDISTRIBUTION("CIVILPROTECTIONEMERGENCYDISTRIBUTION"),
        CONTRACTMANUFACTURERBUYBACK("CONTRACTMANUFACTURERBUYBACK"),
        COURTORDEREDDESTRUCTIONDISTRIBUTION("COURTORDEREDDESTRUCTIONDISTRIBUTION"),
        CUSTOMSCLEARANCEDISTRIBUTION("CUSTOMSCLEARANCEDISTRIBUTION"),
        CUSTOMSSALE("CUSTOMSSALE"),
        CUSTOMSZONETRANSFER("CUSTOMSZONETRANSFER"),
        DENTALPRACTITIONERDISTRIBUTION("DENTALPRACTITIONERDISTRIBUTION"),
        DONATION("DONATION"),
        EMERGENCYMEDICALPRACTITIONERDISTRIBUTION("EMERGENCYMEDICALPRACTITIONERDISTRIBUTION"),
        EXEMPTEDDISPENSER("EXEMPTEDDISPENSER"),
        FREEOFCHARGEDISTRIBUTION("FREEOFCHARGEDISTRIBUTION"),
        MEDICALCAREDISTRIBUTION("MEDICALCAREDISTRIBUTION"),
        MEDICALPRACTITIONERDISTRIBUTION("MEDICALPRACTITIONERDISTRIBUTION"),
        MILITARYDISTRIBUTION("MILITARYDISTRIBUTION"),
        OPTICALPRACTITIONERDISTRIBUTION("OPTICALPRACTITIONERDISTRIBUTION"),
        PATIENTDISTRIBUTION("PATIENTDISTRIBUTION"),
        PRISONDISTRIBUTION("PRISONDISTRIBUTION"),
        PROVIDERDISTRIBUTION("PROVIDERDISTRIBUTION"),
        REEXPORTDISTRIBUTION("REEXPORTDISTRIBUTION"),
        RESEARCHUNIVERSITYDISTRIBUTION("RESEARCHUNIVERSITYDISTRIBUTION"),
        SAFETYLIFERESERVESDISTRIBUTION("SAFETYLIFERESERVESDISTRIBUTION"),
        SAMPLEDISTRIBUTION("SAMPLEDISTRIBUTION"),
        SCHOOLDISTRIBUTION("SCHOOLDISTRIBUTION"),
        SPECIALMEDICALCAREDISTRIBUTION("SPECIALMEDICALCAREDISTRIBUTION"),
        VETERINARYDISTRIBUTION("VETERINARYDISTRIBUTION"),
        WITHDRAWNPRODUCTCOLLECTION("WITHDRAWNPRODUCTCOLLECTION"),
        DESTRUCTIONDISTRIBUTION("DESTRUCTIONDISTRIBUTION"),
        REEXPORTEMBARGODISTRIBUTION("REEXPORTEMBARGODISTRIBUTION"),
        REEXPORTSANCTIONSDISTRIBUTION("REEXPORTSANCTIONSDISTRIBUTION"),
        CLINICALTRIAL("CLINICALTRIAL");
        private final String value;
        private final static Map<String, SupplyType> CONSTANTS = new HashMap<String, SupplyType>();

        static {
            for (SupplyType c: values()) {
                CONSTANTS.put(c.value, c);
            }
        }

        SupplyType(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return this.value;
        }

        @JsonValue
        public String value() {
            return this.value;
        }

        @JsonCreator
        public static SupplyType fromValue(String value) {
            SupplyType constant = CONSTANTS.get(value);
            if (constant == null) {
                throw new IllegalArgumentException(value);
            } else {
                return constant;
            }
        }

    }

}
