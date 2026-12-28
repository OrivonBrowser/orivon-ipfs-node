//! Making an IPNS record: the node signs it with a key it keeps, and the record is the same bytes
//! [`crate::verify_ipns_record`] reads back and a public DHT server checks before it stores one.
//!
//! The record carries the signed DAG-CBOR `data` and its V2 signature. The V1 fields and signature
//! are set too, because the swarm still has readers that check them; each V1 field repeats a value
//! in `data`, so a reader that compares them finds them equal.

use crate::{
    IpnsEntry, NamesysError, Result, ValidityType, IPNS_RECORD_MAX_SIZE, IPNS_SIGNATURE_PREFIX,
    LIBP2P_KEY_CODEC,
};
use cid::multibase::Base;
use cid::Cid;
use ipld_core::ipld::Ipld;
use libp2p_identity::{Keypair, PublicKey};
use multihash::Multihash;
use prost::Message;
use std::collections::BTreeMap;
use std::time::Duration;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// What a record says. `value` is a path, `/ipfs/<cid>` for a site.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewIpnsRecord {
    pub value: String,
    /// Starts at 0 and rises with every record of one name; a peer keeps the highest it has seen.
    pub sequence: u64,
    /// The record is not valid after this time.
    pub valid_until: OffsetDateTime,
    /// How long a reader may cache the record.
    pub ttl: Duration,
}

/// The IPNS name of a key: the libp2p-key CID in base36 (`k51...` for Ed25519), the form a gateway
/// and a delegated router take in a path.
pub fn ipns_name_of(public: &PublicKey) -> String {
    let hash = Multihash::<64>::from_bytes(&public.to_peer_id().to_bytes())
        .expect("a peer id is a multihash");
    Cid::new_v1(LIBP2P_KEY_CODEC, hash)
        .to_string_of_base(Base::Base36Lower)
        .expect("a CIDv1 has every base")
}

/// The signed record for `new`, as the protobuf bytes a DHT stores and a delegated router takes.
pub fn create_ipns_record(keypair: &Keypair, new: &NewIpnsRecord) -> Result<Vec<u8>> {
    if !new.value.starts_with("/ipfs/") && !new.value.starts_with("/ipns/") {
        return Err(NamesysError::InvalidIpnsRecord(format!(
            "unsupported value path: {}",
            new.value
        )));
    }
    let validity = new
        .valid_until
        .to_offset(time::UtcOffset::UTC)
        .format(&Rfc3339)
        .map_err(|err| NamesysError::InvalidIpnsRecord(format!("validity: {err}")))?
        .into_bytes();
    let ttl = u64::try_from(new.ttl.as_nanos()).unwrap_or(u64::MAX);
    let value = new.value.clone().into_bytes();

    let mut map = BTreeMap::new();
    map.insert("Value".to_string(), Ipld::Bytes(value.clone()));
    map.insert("Validity".to_string(), Ipld::Bytes(validity.clone()));
    map.insert("ValidityType".to_string(), Ipld::Integer(0));
    map.insert("Sequence".to_string(), Ipld::Integer(new.sequence as i128));
    map.insert("TTL".to_string(), Ipld::Integer(ttl as i128));
    let data = serde_ipld_dagcbor::to_vec(&Ipld::Map(map))
        .map_err(|err| NamesysError::InvalidIpnsRecord(format!("data encode failed: {err}")))?;

    let mut signed_v2 = IPNS_SIGNATURE_PREFIX.to_vec();
    signed_v2.extend_from_slice(&data);
    let signature_v2 = sign(keypair, &signed_v2)?;

    // The V1 signature covers value, validity and the name of the validity type, in that order.
    let mut signed_v1 = value.clone();
    signed_v1.extend_from_slice(&validity);
    signed_v1.extend_from_slice(b"EOL");
    let signature_v1 = sign(keypair, &signed_v1)?;

    let entry = IpnsEntry {
        value: Some(value),
        signature_v1: Some(signature_v1),
        validity_type: Some(ValidityType::Eol as i32),
        validity: Some(validity),
        sequence: Some(new.sequence),
        ttl: Some(ttl),
        // An Ed25519 key is inside its own name, so the record does not repeat it.
        pub_key: None,
        signature_v2: Some(signature_v2),
        data: Some(data),
    };
    let bytes = entry.encode_to_vec();
    if bytes.len() > IPNS_RECORD_MAX_SIZE {
        return Err(NamesysError::InvalidIpnsRecord(format!(
            "record is {} bytes, over the {IPNS_RECORD_MAX_SIZE} a record may hold",
            bytes.len()
        )));
    }
    Ok(bytes)
}

fn sign(keypair: &Keypair, message: &[u8]) -> Result<Vec<u8>> {
    keypair
        .sign(message)
        .map_err(|err| NamesysError::InvalidIpnsRecord(format!("signing failed: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ipns_dht_record_key, verify_ipns_record};

    fn record(keypair: &Keypair, value: &str, sequence: u64) -> Vec<u8> {
        create_ipns_record(
            keypair,
            &NewIpnsRecord {
                value: value.to_string(),
                sequence,
                valid_until: OffsetDateTime::now_utc() + time::Duration::hours(48),
                ttl: Duration::from_secs(300),
            },
        )
        .unwrap()
    }

    #[test]
    fn a_record_verifies_under_the_name_of_its_key() {
        let keypair = Keypair::generate_ed25519();
        let name = ipns_name_of(&keypair.public());
        assert!(name.starts_with("k51"), "{name}");
        let bytes = record(&keypair, "/ipfs/bafkqaddwgevxmmraojswg33smq", 3);
        let read = verify_ipns_record(&name, &bytes).unwrap();
        assert_eq!(read.value, "/ipfs/bafkqaddwgevxmmraojswg33smq");
        assert_eq!(read.sequence, 3);
        assert_eq!(read.ttl, 300_000_000_000);
        assert_eq!(read.raw, bytes);
    }

    #[test]
    fn the_name_is_the_same_whichever_form_a_reader_writes_it() {
        let keypair = Keypair::generate_ed25519();
        let name = ipns_name_of(&keypair.public());
        let peer = keypair.public().to_peer_id().to_string();
        let bytes = record(&keypair, "/ipfs/bafkqaddwgevxmmraojswg33smq", 0);
        verify_ipns_record(&peer, &bytes).unwrap();
        assert_eq!(
            ipns_dht_record_key(&name).unwrap(),
            ipns_dht_record_key(&peer).unwrap()
        );
    }

    #[test]
    fn another_key_cannot_speak_for_a_name() {
        let theirs = Keypair::generate_ed25519();
        let mine = Keypair::generate_ed25519();
        let bytes = record(&mine, "/ipfs/bafkqaddwgevxmmraojswg33smq", 1);
        assert!(verify_ipns_record(&ipns_name_of(&theirs.public()), &bytes).is_err());
    }

    #[test]
    fn the_signed_data_lists_its_keys_in_the_order_dag_cbor_requires() {
        let keypair = Keypair::generate_ed25519();
        let bytes = record(&keypair, "/ipfs/bafkqaddwgevxmmraojswg33smq", 1);
        let entry = IpnsEntry::decode(bytes.as_slice()).unwrap();
        let data = entry.data.unwrap();
        // A map of five entries, then the shortest key first: TTL, Value, Sequence, Validity,
        // ValidityType.
        assert_eq!(&data[..5], &[0xa5, 0x63, b'T', b'T', b'L']);
        let at = |needle: &[u8]| data.windows(needle.len()).position(|w| w == needle).unwrap();
        assert!(at(b"Value") < at(b"Sequence"));
        assert!(at(b"Sequence") < at(b"Validity"));
        assert!(at(b"Validity") < at(b"ValidityType"));
    }

    #[test]
    fn the_legacy_fields_repeat_the_signed_data() {
        let keypair = Keypair::generate_ed25519();
        let bytes = record(&keypair, "/ipfs/bafkqaddwgevxmmraojswg33smq", 9);
        let entry = IpnsEntry::decode(bytes.as_slice()).unwrap();
        assert_eq!(entry.sequence, Some(9));
        assert_eq!(entry.ttl, Some(300_000_000_000));
        assert_eq!(entry.validity_type, Some(0));
        let mut v1 = entry.value.clone().unwrap();
        v1.extend_from_slice(entry.validity.as_deref().unwrap());
        v1.extend_from_slice(b"EOL");
        assert!(keypair
            .public()
            .verify(&v1, entry.signature_v1.as_deref().unwrap()));
        assert!(entry.pub_key.is_none());
    }

    #[test]
    fn a_record_that_ended_does_not_verify_and_a_path_must_be_ipfs_or_ipns() {
        let keypair = Keypair::generate_ed25519();
        let name = ipns_name_of(&keypair.public());
        let ended = create_ipns_record(
            &keypair,
            &NewIpnsRecord {
                value: "/ipfs/bafkqaddwgevxmmraojswg33smq".into(),
                sequence: 1,
                valid_until: OffsetDateTime::now_utc() - time::Duration::hours(1),
                ttl: Duration::from_secs(300),
            },
        )
        .unwrap();
        assert!(matches!(
            verify_ipns_record(&name, &ended),
            Err(NamesysError::ExpiredIpnsRecord)
        ));
        let err = create_ipns_record(
            &keypair,
            &NewIpnsRecord {
                value: "https://example.com".into(),
                sequence: 1,
                valid_until: OffsetDateTime::now_utc() + time::Duration::hours(1),
                ttl: Duration::from_secs(300),
            },
        );
        assert!(err.is_err());
    }
}
