"""Rehearse the canonical private manager with exact disposable source checkouts."""
import argparse
from pathlib import Path
import subprocess

ROUTER = "866094d5d2f5a2018acd2e48a230b1b9d794e41c"


def replace_once(text, old, new):
    if text.count(old) != 1:
        raise RuntimeError("expected one exact source seam")
    return text.replace(old, new, 1)


def patch(root, path, update):
    file = root / path
    original = file.read_text()
    changed = update(original)
    if changed == original:
        raise RuntimeError(f"no change to {path}")
    file.write_text(changed)


def append_dependencies(text, section):
    return replace_once(text, section + "\n", section + '''
i2pr-tc-core = { path = "../../../tc/crates/i2pr-tc-core" }
i2pr-tc-i2p = { path = "../../../tc/crates/i2pr-tc-i2p" }
''')


def fixture(text):
    start = text.index('        for (child, protocol, source, remote) in [', text.index("fn run_datagram_with_public_sdk"))
    end = text.index("        let oversized = DatagramRequest::Send {", start)
    return text[:start] + r'''        use i2pr_tc_core::dht::{DestinationHash, InfoHash, KrpcLimits, KrpcMessage, NodeId, Query, Reply};
        use i2pr_tc_i2p::{dht_transport::DhtPorts, identity::Destination, sam::decode_base64};
        session.send(sam, b"NAMING LOOKUP NAME=ME\n").await
            .map_err(|e| FixtureError::Transport(e.to_string()))?;
        let naming = read_sdk_sam_line(&mut session, sam).await?;
        assert!(naming.starts_with("NAMING REPLY RESULT=OK"));
        let encoded = naming.split_whitespace().find_map(|v| v.strip_prefix("VALUE=")).unwrap().trim_matches('"');
        let local = Destination::from_bytes(decode_base64(encoded.as_bytes(), 8192).unwrap()).unwrap();
        use i2pr_tc_i2p::{TransportError, identity::encode_base32,
            sam::{SamLimits, SamReplyKind, SamResult, encode_naming_lookup, parse_reply_block}};
        let checked_lookup = |wire: &str, expected: [u8; 32]| -> Result<Destination, TransportError> {
            let response = parse_reply_block(wire.as_bytes(), &SamLimits::default())?;
            response.require_ok()?;
            let name = format!("{}.b32.i2p", encode_base32(&expected));
            if response.kind() != SamReplyKind::Naming || response.option("NAME") != Some(name.as_str()) {
                return Err(TransportError::Protocol);
            }
            let destination = response.destination("VALUE")?;
            if destination.hash() != expected {
                return Err(TransportError::Address);
            }
            Ok(destination)
        };
        let local_name = format!("{}.b32.i2p", encode_base32(&local.hash()));
        let command = encode_naming_lookup(&local_name).unwrap();
        session.send(sam, &command).await
            .map_err(|e| FixtureError::Transport(e.to_string()))?;
        let local_reply = read_sdk_sam_line(&mut session, sam).await?;
        assert_eq!(checked_lookup(&local_reply, local.hash()).unwrap(), local);

        let missing_hash = [0xA5; 32];
        assert_ne!(missing_hash, local.hash());
        let missing_name = format!("{}.b32.i2p", encode_base32(&missing_hash));
        let command = encode_naming_lookup(&missing_name).unwrap();
        session.send(sam, &command).await
            .map_err(|e| FixtureError::Transport(e.to_string()))?;
        let missing_reply = read_sdk_sam_line(&mut session, sam).await?;
        let missing = parse_reply_block(missing_reply.as_bytes(), &SamLimits::default()).unwrap();
        assert_eq!(missing.kind(), SamReplyKind::Naming);
        assert_eq!(missing.result(), Some(SamResult::KeyNotFound));
        assert!(matches!(checked_lookup(&missing_reply, missing_hash),
            Err(TransportError::SamReply(SamResult::KeyNotFound))));
        assert!(matches!(checked_lookup(&local_reply, missing_hash), Err(TransportError::Protocol)));
        let relabelled = format!("NAMING REPLY RESULT=OK NAME={} VALUE={}", missing_name, encoded);
        assert!(matches!(checked_lookup(&relabelled, missing_hash), Err(TransportError::Address)));
        let oversized = "A".repeat(SamLimits::default().max_reply_bytes + 1);
        assert!(checked_lookup(&oversized, local.hash()).is_err());
        transcript::note(&request.transcript, "tc-naming-row",
            serde_json::json!({"local_hash_verified":true, "nonlocal_key_not_found":true,
                "wrong_name_refused":true, "wrong_hash_refused":true, "bounded_reply":true}))?;
        let ports = DhtPorts::new(301).unwrap();
        let remote = DhtPorts::new(401).unwrap();
        let local_id = NodeId::from_destination(DestinationHash(local.hash()), ports.query, [0x11; 14]).unwrap();
        let remote_id = NodeId::from_destination(DestinationHash([0xA5; 32]), remote.query, [0x22; 14]).unwrap();
        let info_hash = InfoHash([0x33; 20]);
        let wrong_style = DatagramRequest::Send {
            primary_id: "grant-primary".into(),
            child_id: "signed".into(),
            destination_hash: [0xA5; 32],
            source_port: ports.query,
            destination_port: remote.response,
            protocol: 18,
            options: vec![],
            payload: vec![1],
        };
        assert_eq!(private_datagram_exchange(&mut session, channel, &wrong_style).await?, DatagramReply::Rejected);
        let mut token = Vec::new();
        for (child, protocol, target, transaction) in [
            ("signed", 17u8, remote.query, b"get".as_slice()),
            ("raw", 18u8, remote.response, b"announce".as_slice()),
        ] {
            let query = if protocol == 17 {
                Query::GetPeers { id: local_id, info_hash, noseed: false }
            } else {
                assert!(!token.is_empty());
                Query::AnnouncePeer { id: local_id, info_hash, token: token.clone(), port: ports.query, seed: false }
            };
            let payload = KrpcMessage::Query { transaction: transaction.to_vec(), query }
                .encode(KrpcLimits::default()).unwrap();
            let send = DatagramRequest::Send {
                primary_id: "grant-primary".into(),
                child_id: child.into(),
                destination_hash: [0xA5; 32],
                source_port: ports.query,
                destination_port: target,
                protocol,
                options: vec![],
                payload,
            };
            assert_eq!(private_datagram_exchange(&mut session, channel, &send).await?, DatagramReply::Sent);
            transcript::note(&request.transcript, "datagram-sent", serde_json::json!(protocol))?;
            let receive = DatagramRequest::Receive {
                primary_id: "grant-primary".into(),
                child_id: "raw".into(),
            };
            let signed_receive = DatagramRequest::Receive {
                primary_id: "grant-primary".into(),
                child_id: "signed".into(),
            };
            assert_eq!(private_datagram_exchange(&mut session, channel, &signed_receive).await?, DatagramReply::Empty);
            let mut received = None;
            for _ in 0..1024 {
                match private_datagram_exchange(&mut session, channel, &receive).await? {
                    DatagramReply::Event(event) => { received = Some(event); break; }
                    DatagramReply::Empty => {}
                    other => panic!("unexpected DHT response: {other:?}"),
                }
            }
            let event = received.expect("contained raw reply");
            assert_eq!((event.protocol, event.source_port, event.destination_port), (18, remote.query, ports.response));
            assert!(!event.sender_authenticated);
            assert_eq!(event.from_hash, [0; 32]);
            let decoded = KrpcMessage::decode(&event.payload, KrpcLimits::default()).unwrap();
            let KrpcMessage::Reply { transaction: received_tx, reply } = decoded else { panic!("not a KRPC reply") };
            assert_eq!(received_tx, transaction);
            match (protocol, reply) {
                (17, Reply::Peers { id, token: issued, peers, .. }) => {
                    assert_eq!(id, remote_id);
                    assert!(peers.is_empty());
                    assert!(!issued.is_empty());
                    token = issued;
                }
                (18, Reply::Pong { id }) => assert_eq!(id, remote_id),
                _ => panic!("wrong KRPC reply type"),
            }
            transcript::note(&request.transcript, "datagram-received",
                serde_json::json!({"protocol": 18, "authenticated": false}))?;
            transcript::note(&request.transcript, "tc-dht-row",
                serde_json::json!({"request_protocol": protocol, "response_protocol":18,
                    "request_source":ports.query, "request_target":target,
                    "response_source":remote.query, "response_target":ports.response}))?;
        }
''' + text[end:]


def echo(text):
    start = text.index("    fn qualify_private_datagram_echo(")
    cut = text.index("        if request.destination_hash != [0xA5; 32] {", start)
    end = text.index("        let primary =", cut)
    text = text[:cut] + '        assert_eq!(request.destination_hash, [0xA5; 32], "contained fixture route only");\n' + text[end:]
    start = text.index("            let mut rng = i2pr_crypto::OsRng;", start)
    end = text.index("            let incoming =", start)
    return text[:start] + r'''            use i2pr_tc_core::dht::{CompactNode, DestinationHash, DhtCore, NodeId, KrpcMessage, KrpcLimits, Query};
            use i2pr_tc_i2p::{dht_transport::{answer_signed_query, answer_raw_announce}, identity::Destination};
            let remote_hash = DestinationHash([0xA5; 32]);
            let remote_id = NodeId::from_destination(remote_hash, 401, [0x22; 14]).unwrap();
            let mut core = DhtCore::new(
                CompactNode { id: remote_id, destination: remote_hash, query_port: 401 },
                [0x44; 32], 1,
            ).unwrap();
            assert_eq!(received.source_port, 301);
            let (target, response) = if envelope.protocol == 17 {
                assert_eq!(envelope.destination_port, 401);
                assert!(received.sender_authenticated);
                let sender = Destination::from_bytes(received.from_destination.expect("signed destination")).unwrap();
                assert_eq!(sender.hash(), destination_hash);
                assert!(answer_signed_query(&mut core, &received.payload, &sender, 302, 1).is_err());
                let (port, bytes, response) = answer_signed_query(&mut core, &received.payload, &sender, 301, 1).unwrap();
                assert_eq!(port, 302);
                (response.destination.0, bytes)
            } else {
                assert_eq!(envelope.protocol, 18);
                assert_eq!(envelope.destination_port, 402);
                assert!(!received.sender_authenticated);
                assert_eq!(received.from_hash, destination_hash);
                assert!(received.from_destination.is_none());
                let mut wrong = KrpcMessage::decode(&received.payload, KrpcLimits::default()).unwrap();
                let KrpcMessage::Query { query: Query::AnnouncePeer { token, .. }, .. } = &mut wrong else { panic!("not raw announce") };
                token[0] ^= 1;
                let invalid = wrong.encode(KrpcLimits::default()).unwrap();
                assert!(answer_raw_announce(&mut core, &invalid, 301, 1).is_err());
                let (hash, bytes, response) = answer_raw_announce(&mut core, &received.payload, 301, 1).unwrap();
                assert_eq!(hash.0, response.destination.0);
                (hash.0, bytes)
            };
            assert_eq!(target, destination_hash);
            let mut rng = i2pr_crypto::OsRng;
            let sender = DestinationIdentity::generate(&mut rng).unwrap();
            let mut sender_manager = DatagramManager::new();
            let reply = sender_manager
                .send(
                    &sender,
                    &DatagramSendRequest {
                        destination_hash: target,
                        source_port: 401,
                        destination_port: 302,
                        protocol: 18,
                        options: None,
                        payload: response,
                    },
                )
                .unwrap();
''' + text[end:]


def transcript(text):
    old = '        assert_eq!(received, 4);'
    return replace_once(text, old, old + '''
        let dht_rows = outcome.transcript.iter().filter(|row|
            row.get("step").and_then(|value| value.as_str()) == Some("tc-dht-row")
        ).collect::<Vec<_>>();
        assert_eq!(dht_rows.len(), 4);
        assert_eq!(dht_rows.iter().filter(|row| row["detail"]["request_protocol"] == 17).count(), 2);
        assert_eq!(dht_rows.iter().filter(|row| row["detail"]["request_protocol"] == 18).count(), 2);
        for row in dht_rows {
            let detail = &row["detail"];
            assert_eq!(detail["request_source"], 301);
            assert_eq!(detail["response_protocol"], 18);
            assert_eq!(detail["response_source"], 401);
            assert_eq!(detail["response_target"], 302);
            assert_eq!(detail["request_target"], if detail["request_protocol"] == 17 { 401 } else { 402 });
        }
        let naming = outcome.transcript.iter().filter(|row|
            row.get("step").and_then(|value| value.as_str()) == Some("tc-naming-row")
        ).collect::<Vec<_>>();
        assert_eq!(naming.len(), 2);
        for row in naming {
            for key in ["local_hash_verified", "nonlocal_key_not_found", "wrong_name_refused",
                "wrong_hash_refused", "bounded_reply"] {
                assert_eq!(row["detail"][key], true);
            }
        }
        eprintln!("TC managed private naming: 2 local hash matches and nonlocal refusals");
        eprintln!("TC DHT contained signed GetPeers and raw token-authorized announce: 4 matched raw replies");
''')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("router", type=Path)
    args = parser.parse_args()
    root = args.router.resolve()
    assert subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip() == ROUTER
    assert subprocess.check_output(["git", "-C", str(root), "status", "--porcelain"], text=True) == ""
    patch(root, "crates/i2pr-app-fixture/Cargo.toml", lambda text: append_dependencies(text, "[dependencies]"))
    patch(root, "crates/i2pr-daemon/Cargo.toml", lambda text: append_dependencies(text, "[dev-dependencies]"))
    patch(root, "crates/i2pr-app-fixture/src/main.rs", fixture)
    patch(root, "crates/i2pr-daemon/src/sam.rs", echo)
    patch(root, "crates/i2pr-daemon/src/app_runtime_qualification.rs", transcript)


if __name__ == "__main__":
    main()
