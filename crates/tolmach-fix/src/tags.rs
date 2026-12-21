//! Tag numbers used by the session layer and the bundled venues.
#![allow(missing_docs)]

use crate::Tag;

pub const BEGIN_STRING: Tag = 8;
pub const BODY_LENGTH: Tag = 9;
pub const CHECK_SUM: Tag = 10;
pub const MSG_TYPE: Tag = 35;
pub const MSG_SEQ_NUM: Tag = 34;
pub const SENDER_COMP_ID: Tag = 49;
pub const SENDER_SUB_ID: Tag = 50;
pub const TARGET_COMP_ID: Tag = 56;
pub const TARGET_SUB_ID: Tag = 57;
pub const SENDING_TIME: Tag = 52;
pub const ORIG_SENDING_TIME: Tag = 122;
pub const POSS_DUP_FLAG: Tag = 43;
pub const DELIVER_TO_COMP_ID: Tag = 128;
pub const ON_BEHALF_OF_COMP_ID: Tag = 115;

pub const BEGIN_SEQ_NO: Tag = 7;
pub const END_SEQ_NO: Tag = 16;
pub const NEW_SEQ_NO: Tag = 36;
pub const GAP_FILL_FLAG: Tag = 123;
pub const TEST_REQ_ID: Tag = 112;
pub const TEXT: Tag = 58;
pub const REF_SEQ_NUM: Tag = 45;
pub const REF_MSG_TYPE: Tag = 372;
pub const SESSION_REJECT_REASON: Tag = 373;
pub const ENCRYPT_METHOD: Tag = 98;
pub const HEART_BT_INT: Tag = 108;
pub const RESET_SEQ_NUM_FLAG: Tag = 141;
pub const NEXT_EXPECTED_MSG_SEQ_NUM: Tag = 789;
pub const USERNAME: Tag = 553;
pub const PASSWORD: Tag = 554;
pub const RAW_DATA_LENGTH: Tag = 95;
pub const RAW_DATA: Tag = 96;
pub const HEADLINE: Tag = 148;

// Market data
pub const MD_REQ_ID: Tag = 262;
pub const SUBSCRIPTION_REQUEST_TYPE: Tag = 263;
pub const MARKET_DEPTH: Tag = 264;
pub const MD_UPDATE_TYPE: Tag = 265;
pub const AGGREGATED_BOOK: Tag = 266;
pub const NO_MD_ENTRY_TYPES: Tag = 267;
pub const MD_ENTRY_TYPE: Tag = 269;
pub const NO_RELATED_SYM: Tag = 146;
pub const SYMBOL: Tag = 55;
pub const SECURITY_ID: Tag = 48;
pub const SECURITY_ID_SOURCE: Tag = 22;
pub const PRODUCT: Tag = 460;
pub const NO_MD_ENTRIES: Tag = 268;
pub const MD_UPDATE_ACTION: Tag = 279;
pub const MD_ENTRY_PX: Tag = 270;
pub const MD_ENTRY_SIZE: Tag = 271;
pub const MD_ENTRY_TIME: Tag = 273;
pub const MD_ENTRY_DATE: Tag = 272;
pub const QUOTE_CONDITION: Tag = 276;
pub const MD_ENTRY_ORIGINATOR: Tag = 282;
pub const QUOTE_ENTRY_ID: Tag = 299;
pub const MIN_QTY: Tag = 110;
pub const MD_REQ_REJ_REASON: Tag = 281;
pub const CURRENCY: Tag = 15;
pub const FUT_SETT_DATE: Tag = 541;

// Orders
pub const CL_ORD_ID: Tag = 11;
pub const ORIG_CL_ORD_ID: Tag = 41;
pub const ORDER_ID: Tag = 37;
pub const EXEC_ID: Tag = 17;
pub const EXEC_TYPE: Tag = 150;
pub const ORD_STATUS: Tag = 39;
pub const SIDE: Tag = 54;
pub const ORDER_QTY: Tag = 38;
pub const ORD_TYPE: Tag = 40;
pub const PRICE: Tag = 44;
pub const TIME_IN_FORCE: Tag = 59;
pub const TRANSACT_TIME: Tag = 60;
pub const LAST_QTY: Tag = 32;
pub const LAST_PX: Tag = 31;
pub const CUM_QTY: Tag = 14;
pub const LEAVES_QTY: Tag = 151;
pub const AVG_PX: Tag = 6;
pub const ORD_REJ_REASON: Tag = 103;
pub const CXL_REJ_REASON: Tag = 102;
pub const CXL_REJ_RESPONSE_TO: Tag = 434;
pub const ACCOUNT: Tag = 1;
pub const SETTL_DATE: Tag = 64;
pub const TRADE_DATE: Tag = 75;
pub const HANDL_INST: Tag = 21;

/// Length/data pairs: the data field may contain SOH, so it is read by length.
pub(crate) const DATA_FIELDS: &[(Tag, Tag)] = &[
    (90, 91),   // SecureDataLen -> SecureData
    (93, 89),   // SignatureLength -> Signature
    (95, 96),   // RawDataLength -> RawData
    (212, 213), // XmlDataLen -> XmlData
    (348, 349),
    (350, 351),
    (352, 353),
    (354, 355),
    (356, 357),
    (358, 359),
    (360, 361),
    (362, 363),
    (364, 365),
    (445, 446),
    (618, 619),
    (621, 622),
];

/// Tags whose values are credentials and must never be logged.
pub const SECRET_TAGS: &[Tag] = &[USERNAME, PASSWORD, RAW_DATA, 925 /* NewPassword */, 91, 89];
