use cqg::{
    codec::{decode_client, decode_server},
    proto::{
        market_data_2::RealTimeMarketData,
        metadata_2::ContractMetadata,
        user_session_2::{LoggedOff, LogonResult, Ping},
        web_api_2::{ClientMsg, ServerMsg},
        FILE_DESCRIPTOR_SET,
    },
    session::{self, BaseTime, Credentials, LoggedOffNotice, LogonRejected},
};
use prost::Message;
use prost_types::{field_descriptor_proto::Label, FileDescriptorSet, Timestamp};

#[test]
fn logon_is_the_only_payload_and_preserves_explicit_false() {
    let message = session::logon(
        Credentials::Password {
            username: "fixture-user",
            password: "fixture-password",
            one_time_password: Some("fixture-otp"),
            client_app_id: "test-app",
            private_label: Some("test-label"),
        },
        "phase-1-test",
    )
    .unwrap();
    let decoded = decode_client(&message.encode_to_vec()).unwrap();
    let logon = decoded.logon.unwrap();
    assert_eq!(logon.protocol_version_major, Some(2));
    assert_eq!(logon.protocol_version_minor, Some(303));
    assert_eq!(logon.drop_concurrent_session, Some(false));
    assert_eq!(logon.user_name.as_deref(), Some("fixture-user"));
    assert_eq!(logon.password.as_deref(), Some("fixture-password"));
    assert_eq!(logon.one_time_password.as_deref(), Some("fixture-otp"));
    assert!(
        ClientMsg {
            logon: Some(logon),
            ..Default::default()
        } == message
    );

    let token_logon = session::logon(Credentials::AccessToken("fixture-token"), "test")
        .unwrap()
        .logon
        .unwrap();
    assert_eq!(token_logon.access_token.as_deref(), Some("fixture-token"));
    assert!(
        token_logon.user_name.is_none()
            && token_logon.password.is_none()
            && token_logon.one_time_password.is_none()
    );
    assert!(session::logon(Credentials::AccessToken(""), "test").is_err());
}

#[test]
fn server_envelope_preserves_independent_fields_and_unknown_enum() {
    let mut message = ServerMsg {
        ping: Some(Ping {
            token: None,
            ping_utc_time: 0,
        }),
        logged_off: Some(LoggedOff {
            logoff_reason: 10_001,
            forced_logoff_reason: Some(0),
            ..Default::default()
        }),
        ..Default::default()
    };
    message.real_time_market_data.push(RealTimeMarketData {
        contract_id: 10,
        ..Default::default()
    });
    message.real_time_market_data.push(RealTimeMarketData {
        contract_id: 11,
        ..Default::default()
    });
    let decoded = decode_server(&message.encode_to_vec()).unwrap();
    assert!(decoded == message);
    assert_eq!(decoded.real_time_market_data.len(), 2);
    let notice = LoggedOffNotice::from(decoded.logged_off.as_ref().unwrap());
    assert_eq!((notice.reason, notice.forced_reason), (10_001, Some(0)));

    let metadata = ContractMetadata {
        price_display_mode: Some(9_999), // A proto enum, distinct from uint32 status fields.
        expiration_utc_timestamp: Some(Timestamp {
            seconds: 1,
            nanos: 2,
        }),
        ..Default::default()
    };
    let decoded = ContractMetadata::decode(metadata.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded.price_display_mode, Some(9_999));
    assert_eq!(
        decoded.expiration_utc_timestamp,
        metadata.expiration_utc_timestamp
    );
}

#[test]
fn proto2_descriptor_and_prost_presence_behavior() {
    let descriptors = FileDescriptorSet::decode(FILE_DESCRIPTOR_SET).unwrap();
    let session = descriptors
        .file
        .iter()
        .find(|file| file.package.as_deref() == Some("user_session_2"))
        .unwrap();
    let ping = session
        .message_type
        .iter()
        .find(|message| message.name.as_deref() == Some("Ping"))
        .unwrap();
    assert_eq!(ping.field[0].label(), Label::Optional);
    assert_eq!(ping.field[1].label(), Label::Required);
    let explicit_zero = Ping {
        token: Some(String::new()),
        ping_utc_time: 0,
    };
    assert_eq!(explicit_zero.encode_to_vec(), [0x0a, 0, 0x10, 0]);
    assert_eq!(
        Ping::decode([0x0a, 0, 0x10, 0].as_slice())
            .unwrap()
            .token
            .as_deref(),
        Some("")
    );
    // prost exposes required scalar fields directly. Missing wire fields decode
    // as their defaults, while optional fields retain their presence.
    let absent = Ping::decode([].as_slice()).unwrap();
    assert_eq!(absent.ping_utc_time, 0);
    assert_eq!(absent.token, None);

    let envelope = ServerMsg {
        ping: Some(explicit_zero),
        ..Default::default()
    };
    assert!(decode_server(&envelope.encode_to_vec())
        .unwrap()
        .ping
        .is_some());
    let server = descriptors
        .file
        .iter()
        .find(|file| file.package.as_deref() == Some("WebAPI_2"))
        .unwrap();
    let server = server
        .message_type
        .iter()
        .find(|message| message.name.as_deref() == Some("ServerMsg"))
        .unwrap();
    let ping_tag = server
        .field
        .iter()
        .find(|field| field.name.as_deref() == Some("ping"))
        .unwrap()
        .number() as u32;
    let mut missing_required = Vec::new();
    prost::encoding::encode_key(
        ping_tag,
        prost::encoding::WireType::LengthDelimited,
        &mut missing_required,
    );
    missing_required.push(0);
    assert!(decode_server(&missing_required)
        .err()
        .unwrap()
        .to_string()
        .contains("Ping.ping_utc_time"));
}

#[test]
fn session_messages_and_timestamps() {
    let mut result = LogonResult {
        result_code: 0,
        base_time: "1969-12-31T23:59:59".into(),
        protocol_version_major: 2,
        protocol_version_minor: 303,
        server_time: 1_001,
        session_token: Some("fixture-session-token".into()),
        inactivity_timeout: Some(15),
        ..Default::default()
    };
    let parsed = session::parse_logon_result(&result).unwrap();
    assert_eq!(parsed.server_time_us, 1_000);
    assert_eq!(parsed.inactivity_timeout_minutes, Some(15));
    assert!(!format!("{parsed:?}").contains("fixture-session-token"));
    assert_eq!(
        parsed.base_time,
        BaseTime::parse("1970-01-01T01:59:59+02:00").unwrap()
    );
    assert!(parsed.base_time.timestamp_us(i64::MAX).is_err());

    let message = session::pong(
        &Ping {
            token: Some(String::new()),
            ping_utc_time: -1,
        },
        parsed.base_time,
        -1_001,
    );
    let pong = message.pong.unwrap();
    assert_eq!(pong.token.as_deref(), Some(""));
    assert_eq!(pong.ping_utc_time, -1);
    assert_eq!(pong.pong_utc_time, 998);
    assert!(session::logoff().logoff.is_some());

    result.protocol_version_minor -= 1;
    assert!(session::parse_logon_result(&result).is_err());
    result.result_code = 9009;
    let error = session::parse_logon_result(&result).unwrap_err();
    assert_eq!(
        error.downcast_ref::<LogonRejected>(),
        Some(&LogonRejected(9009))
    );

    assert_eq!(
        session::timestamp_us(&Timestamp {
            seconds: -1,
            nanos: 999_999_999
        })
        .unwrap(),
        -1
    );
    assert!(session::timestamp_us(&Timestamp {
        seconds: 1,
        nanos: -1
    })
    .is_err());
    assert!(session::timestamp_us(&Timestamp {
        seconds: i64::MAX,
        nanos: 0
    })
    .is_err());
}
