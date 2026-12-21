//! One ML-KEM-768 encapsulation per HTTP channel or single-use WS ticket.
use libcrux_ml_kem::mlkem768::{self, MlKem768PublicKey};
use rand::TryRngCore;
use sha2::{Digest, Sha256};
use std::io;
use zeroize::Zeroizing;

pub const PUBLIC_BYTES: usize = 1184;
pub const MATERIAL_BYTES: usize = 64;

pub struct Encapsulated {
    pub ciphertext: [u8; 1088],
    pub material: Zeroizing<[u8; MATERIAL_BYTES]>,
}

pub fn encapsulate(public: &[u8]) -> io::Result<Encapsulated> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "invalid ML-KEM-768 public key");
    let key = MlKem768PublicKey::try_from(public).map_err(|_| invalid())?;
    if !mlkem768::validate_public_key(&key) {
        return Err(invalid());
    }
    let mut coins = Zeroizing::new([0u8; 32]);
    rand::rngs::OsRng
        .try_fill_bytes(&mut *coins)
        .map_err(io::Error::other)?;
    let (ciphertext, secret) = mlkem768::encapsulate(&key, *coins);
    let secret = Zeroizing::new(secret);
    let mut material = Zeroizing::new([0u8; MATERIAL_BYTES]);
    material[..32].copy_from_slice(&*secret);
    material[32..].copy_from_slice(
        &Sha256::new()
            .chain_update(b"obsetync/v3/ml-kem-768")
            .chain_update(public)
            .chain_update(ciphertext.as_slice())
            .finalize(),
    );
    Ok(Encapsulated {
        ciphertext: ciphertext.into(),
        material,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_encapsulation_keys_and_uses_fresh_randomness() {
        assert!(encapsulate(&[0; PUBLIC_BYTES - 1]).is_err());
        assert!(encapsulate(&[0xff; PUBLIC_BYTES]).is_err());
        let pair = mlkem768::generate_key_pair([17; 64]);
        let first = encapsulate(pair.pk()).unwrap();
        let second = encapsulate(pair.pk()).unwrap();
        assert_ne!(first.ciphertext, second.ciphertext);
        assert_eq!(
            mlkem768::decapsulate(pair.private_key(), &first.ciphertext.into()),
            first.material[..32],
        );
    }
}
