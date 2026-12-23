"""In this module are shared constants."""

from typing import Final

GROUP_NAME: Final = "share_mover"

YIPIT_SOURCE_TABLE: Final = (
    "FDDKJIL_KVB16233_YIPITDATA_DELIVERY_INDIGOMOUNTAIN_SHARE.YIPITDATA."
    "GRILLS_KPIS_MONTHLY_V1_INDIGOMOUNTAIN_VIEW"
)
YIPIT_TARGET_TABLE: Final = "yipit.GRILLS_KPIS_MONTHLY_V1_INDIGOMOUNTAIN_VIEW"

# Sometimes using double quotes in the source tables because they are case-sensitive
SALESFORCE_QA_SOURCE_DB: Final = (
    "RBB92105_PROD1CDP1ACCOUNT1_SNOWFLAKE_QA_00DDV000003LOVWMAY"
)
SALESFORCE_QA_SOURCE_SCHEMA: Final = '"schema_Snowflake_QA"'
SALESFORCE_QA_TARGET_SCHEMA: Final = "salesforce_qa"
SALESFORCE_QA_TABLE_NAMES: Final = [
    '"Account_QA__dll"',
    '"Address_Home__dll"',
    '"AgentHistory_c_Home__dll"',
    '"CreditMemoLine_QA__dll"',
    '"CreditMemo_QA__dll"',
    '"CurrencyType_Home__dll"',
    '"DispositionOutcome_c_Home__dll"',
    '"FulfillmentOrderItemAdjustment_QA__dll"',
    '"FulfillmentOrderItemTax_QA__dll"',
    '"FulfillmentOrderLineItem_QA__dll"',
    '"FulfillmentOrder_QA__dll"',
    '"InvoiceLine_Home__dll"',
    '"Invoice_QA__dll"',
    '"LocationGroupAssignment_Home__dll"',
    '"LocationGroup_Home__dll"',
    '"Location_Home__dll"',
    '"OrderAdjustmentGroupSummary_QA__dll"',
    '"OrderDeliveryGroupSummary_QA__dll"',
    '"OrderDeliveryMethod_QA__dll"',
    '"OrderItemAdjustmentLineSummary_QA__dll"',
    '"OrderItemSummaryChange_QA__dll"',
    '"OrderItemSummary_QA__dll"',
    '"OrderItemTaxLineItemSummary_QA__dll"',
    '"OrderPaymentSummary_QA__dll"',
    '"OrderSummaryFeed_QA__dll"',
    '"OrderSummary_QA__dll"',
    '"OrderUploadDataStaging_c_SNDEV__dll"',
    '"Payment_Home__dll"',
    '"PaymentGateway_Home__dll"',
    '"PaymentGatewayProvider_Home__dll"',
    '"PaymentLineInvoice_QA__dll"',
    '"PaymentMethod_Home__dll"',
    '"Product2_QA__dll"',
    '"RefundLinePayment_Home__dll"',
    '"Refund_Home__dll"',
    '"ReturnOrderLineItem_QA__dll"',
    '"ReturnOrder_QA__dll"',
    '"SalesChannel_QA__dll"',
    '"ShipmentItem_QA__dll"',
    '"Shipment_QA__dll"',
    '"ShippingCarrierMethod_Home__dll"',
    '"ShippingCarrier_Home__dll"',
    '"User_SNDEV__dll"',
    '"Warranty_c_QA__dll"',
    '"WebStore_Home__dll"',
]

# Production Salesforce constants
SALESFORCE_PROD_SOURCE_DB: Final = (
    "RBB92105_PROD1CDP1ACCOUNT1_SNOWFLAKE_PROD_00DHS000008NIDIMAE"
)
SALESFORCE_PROD_SOURCE_SCHEMA: Final = '"schema_Snowflake_PROD"'
SALESFORCE_PROD_TARGET_SCHEMA: Final = "salesforce_prod"
SALESFORCE_PROD_TABLE_NAMES: Final = [
    '"Account_Home__dll"',
    '"Address_Home__dll"',
    '"AgentHistory_c_Home__dll"',
    '"AiAgentInteraction__dll"',
    '"AiAgentInteractionMessage__dll"',
    '"AiAgentInteractionStep__dll"',
    '"AiAgentSession__dll"',
    '"AiAgentSessionParticipant__dll"',
    '"CategorySymptom_c_Home__dll"',
    '"CreditMemo_Home__dll"',
    '"CreditMemoInvApplication_Home__dll"',
    '"CreditMemoLine_Home__dll"',
    '"DispositionOutcome_c_Home__dll"',
    '"CurrencyType_Home__dll"',
    '"FulfillmentOrder_Home__dll"',
    '"FulfillmentOrderItemAdjustment_Home__dll"',
    '"FulfillmentOrderItemTax_Home__dll"',
    '"FulfillmentOrderLineItem_Home__dll"',
    '"Invoice_Home__dll"',
    '"InvoiceLine_Home__dll"',
    '"Location_Home__dll"',
    '"LocationGroup_Home__dll"',
    '"LocationGroupAssignment_Home__dll"',
    '"OrderAdjustmentGroupSummary_Home__dll"',
    '"OrderDeliveryGroupSummary_Home__dll"',
    '"OrderDeliveryMethod_Home__dll"',
    '"OrderItemAdjustmentLineSummary_Home__dll"',
    '"OrderItemSummary_Home__dll"',
    '"OrderItemSummaryChange_Home__dll"',
    '"OrderItemTaxLineItemSummary_Home__dll"',
    '"OrderPaymentSummary_Home__dll"',
    '"OrderSummary_Home__dll"',
    '"OrderSummaryFeed_Home__dll"',
    '"OrderSummaryRelationship_Home__dll"',
    '"OrderUploadDataStaging_c_Home__dll"',
    '"Payment_Home__dll"',
    '"PaymentAuthAdjustment_Home__dll"',
    '"PaymentAuthorization_Home__dll"',
    '"PaymentGateway_Home__dll"',
    '"PaymentGatewayProvider_Home__dll"',
    '"PaymentLineInvoice_Home__dll"',
    '"PaymentMethod_Home__dll"',
    '"Product2_Home__dll"',
    '"Refund_Home__dll"',
    '"RefundLinePayment_Home__dll"',
    '"ReturnOrder_Home__dll"',
    '"ReturnOrderLineItem_Home__dll"',
    '"SalesChannel_Home__dll"',
    '"sfm_AiAgentMoment__dll"',
    '"sfm_AiAgentMomentInteraction__dll"',
    '"sfm_AiAgentTag__dll"',
    '"sfm_AiAgentTagAssociation__dll"',
    '"sfm_AiAgentTagDefinition__dll"',
    '"sfm_AiAgentTagDefinitionAssociation__dll"',
    '"Shipment_Home__dll"',
    '"ShipmentItem_Home__dll"',
    '"ShippingCarrier_Home__dll"',
    '"ShippingCarrierMethod_Home__dll"',
    '"ssot__AiAgentInteractionMessage__dlm"',
    '"ssot__AiAgentInteractionStep__dlm"',
    '"ssot__AiAgentMoment__dlm"',
    '"ssot__AiAgentMomentInteraction__dlm"',
    '"ssot__AiAgentSession__dlm"',
    '"ssot__AiAgentSessionParticipant__dlm"',
    '"ssot__AiAgentTag__dlm"',
    '"ssot__AiAgentTagAssociation__dlm"',
    '"ssot__AiAgentTagDefinition__dlm"',
    '"ssot__AiAgentTagDefinitionAssociation__dlm"',
    '"Symptom_c_Home__dll"',
    '"User_Home__dll"',
    '"Warranty_c_Home__dll"',
    '"WebStore_Home__dll"',
]
