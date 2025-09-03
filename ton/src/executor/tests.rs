use std::sync::Arc;
use tonlib::{
    address::TonAddress,
    cell::{Cell, CellBuilder},
};

use crate::executor::data::{MessageInfoCommon, MessageInfoInternal};

use crate::executor::encoder::TonCellEncoder;
use transmitter_common::data::{
    default_meta, OperationData, ProtocolId, SignedOperation, TransmitterSignature,
};

#[test]
fn test_encode_bytes() {
    let mut bytes = vec![0xff; 32];
    bytes.extend(vec![0xee; 40]);
    let cell = TonCellEncoder::encode_bytes(&bytes).unwrap();

    let expected = Cell::new(
        vec![0xff; 32],
        256,
        vec![Arc::new(
            Cell::new(
                vec![0xee; 32],
                256,
                vec![Arc::new(
                    Cell::new(vec![0xee; 8], 64, vec![], false).unwrap(),
                )],
                false,
            )
            .unwrap(),
        )],
        false,
    )
    .unwrap();
    assert_eq!(expected, cell);
}

#[test]
fn test_encode_execute_operation() {
    let signed_operation = SignedOperation {
        operation_data: OperationData {
            protocol_id: ProtocolId(*b"photon-gov\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"),
            meta: default_meta(),
            src_chain_id: 2,
            src_block_number: 3,
            src_op_tx_id: vec![4; 64],
            nonce: 6,
            dest_chain_id: 7,
            // 32 bit of workchain and the hash-part of address
            protocol_addr: hex::decode("000000005698D3FE145C9CFCF2707C486495AD3291AE2035186FF140B34C20F92510D3E3").unwrap(),
            function_selector: vec![
                0x00, 0x20, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x45, 0xa0, 0x04, 0xb9,
            ],
            params: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            reserved: vec![],
        },
        signatures: vec![
            TransmitterSignature {
                v: 0,
                r: hex::decode("fd9752fbf037128f4dcc0776c7cc8deec9cc02c92871cd30b03f9d266d33f0a4")
                    .unwrap(),
                s: hex::decode("4371cf9725326fa92186160237bd6ac72cbb3ab76e439ee792056e3ace057aa9")
                    .unwrap(),
            },
            TransmitterSignature {
                v: 0,
                r: hex::decode("cffefefd9b611bb6348ccc60f753e356ef12a81bf69d48d7eba491ac68b6b51d")
                    .unwrap(),
                s: hex::decode("6feb5b3139b729a91623cb6f6fcfaa865e82ef41c724e23ab0c93a9b47338773")
                    .unwrap(),
            },
            TransmitterSignature {
                v: 0,
                r: hex::decode("b467f36cd0e4c9a524be17ea9105abc70f9461335429277219ce92e00fbe8402")
                    .unwrap(),
                s: hex::decode("24c183af51cba8b9ed58fe411ef29eac51d69d1a13c0f8a2ab8f40600d2b7eb5")
                    .unwrap(),
            },
        ],
        eob_block_number: 0,
    };

    let cell = TonCellEncoder::encode_execute_operation(signed_operation).unwrap();

    let expected =
        Cell::new(hex::decode("0D84BC5670686F746F6E2D676F760000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000002").unwrap(),
                  800,
                  vec![
                      Arc::new(Cell::new(
                          hex::decode("000000000000000000000000000000000000000000000000000000000000000304040404040404040404040404040404040404040404040404040404040404040404040404040404040404040404040404040404040404040404040404040404").unwrap(),
                          768,
                          vec![Arc::new(Cell::new(hex::decode("00000000000000000000000000000000000000000000000000000000000000060000000000000000000000000000000000000000000000000000000000000007").unwrap(),
                                                  512,
                                                  vec![Arc::new(Cell::new(hex::decode("000000005698D3FE145C9CFCF2707C486495AD3291AE2035186FF140B34C20F92510D3E3").unwrap(),
                                                                          288,
                                                                          vec![],
                                                                          false).unwrap()),
                                                       Arc::new(Cell::new(hex::decode("00200000000000000000000000000000000000000000000000000000000045a004b9").unwrap(), 272, vec![], false).unwrap()),
                                                       Arc::new(Cell::new(hex::decode("0102030405060708090A").unwrap(), 80, vec![], false).unwrap()),
                                                       Arc::default()
                                                  ], false).unwrap())
                          ], false).unwrap()),
                      Arc::new(Cell::new(hex::decode("FD9752FBF037128F4DCC0776C7CC8DEEC9CC02C92871CD30B03F9D266D33F0A44371CF9725326FA92186160237BD6AC72CBB3AB76E439EE792056E3ACE057AA900").unwrap(),
                                         520,
                                         vec![Arc::new(Cell::new(hex::decode("CFFEFEFD9B611BB6348CCC60F753E356EF12A81BF69D48D7EBA491AC68B6B51D6FEB5B3139B729A91623CB6F6FCFAA865E82EF41C724E23AB0C93A9B4733877300").unwrap(),
                                                                 520,
                                                                 vec![Arc::new(Cell::new(hex::decode("B467F36CD0E4C9A524BE17EA9105ABC70F9461335429277219CE92E00FBE840224C183AF51CBA8B9ED58FE411EF29EAC51D69D1A13C0F8A2AB8F40600D2B7EB500").unwrap(),
                                                                                         520,
                                                                                         vec![], false).unwrap())
                                                                 ], false).unwrap())
                                         ], false).unwrap())
                  ], false).unwrap();
    assert_eq!(cell, expected);
}

#[test]
fn test_encode_message_info() {
    let message_info = MessageInfoInternal {
        ihr_disabled: true,
        bounce: false,
        bounced: false,
        src: TonAddress::NULL,
        dest: TonAddress::from_base64_url("EQCz_2uzl8LBDtH4usYisnz-frxvs1n-qpQzuQUVlc_PLC_x")
            .unwrap(),
        value: 50000000,
        ihr_fee: 0,
        forward_fee: 0,
        created_lt: 0,
        created_at: 0,
    };

    let mut builder = CellBuilder::new();
    TonCellEncoder::store_common_message_info(
        MessageInfoCommon::Internal(message_info),
        &mut builder,
    )
    .unwrap();
    let cell = builder.build().unwrap();
    println!("{:?}", cell);
}
