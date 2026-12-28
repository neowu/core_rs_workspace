use std::num::NonZeroU32;

use aws_lc_rs::digest;
use aws_lc_rs::hmac;
use aws_lc_rs::pbkdf2;
use aws_lc_rs::rand;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use framework::exception;
use framework::exception::Exception;

// no channel binding, it needs tls
const HEADER: &str = "n,,";

/// SCRAM-SHA-256 of RFC 5802 / 7677, the client side of one login.
pub(super) struct Scram {
    // the first message without the header, which is part of what both sides sign
    first: String,
}

impl Scram {
    pub(super) fn new() -> Result<Scram, Exception> {
        let mut nonce = [0; 18];
        rand::fill(&mut nonce)?;
        // postgres takes the user from the startup message
        Ok(Scram { first: format!("n=,r={}", STANDARD.encode(nonce)) })
    }

    pub(super) fn first_message(&self) -> String {
        format!("{HEADER}{}", self.first)
    }

    // returns the message, and the signature the server must answer with to prove it knows the password too
    pub(super) fn final_message(&self, password: &str, server_first: &str) -> Result<(String, String), Exception> {
        // other passwords have to be normalized with SASLprep
        if !password.is_ascii() {
            return Err(exception!("password must be ascii"));
        }

        let nonce = attribute(server_first, "r=")?;
        let client_nonce = attribute(&self.first, "r=")?;
        if !nonce.starts_with(client_nonce) {
            return Err(exception!("invalid server nonce"));
        }
        let salt = STANDARD.decode(attribute(server_first, "s=")?)?;
        let iterations: NonZeroU32 = attribute(server_first, "i=")?.parse()?;

        let mut salted_password = [0; digest::SHA256_OUTPUT_LEN];
        pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, iterations, &salt, password.as_bytes(), &mut salted_password);

        let message = format!("c={},r={nonce}", STANDARD.encode(HEADER));
        let signed = format!("{},{server_first},{message}", self.first);

        let client_key = sign(&salted_password, "Client Key");
        let signature = sign(digest::digest(&digest::SHA256, client_key.as_ref()).as_ref(), &signed);
        let proof: Vec<u8> = client_key.as_ref().iter().zip(signature.as_ref()).map(|(key, sign)| key ^ sign).collect();

        let server_signature = sign(sign(&salted_password, "Server Key").as_ref(), &signed);
        Ok((format!("{message},p={}", STANDARD.encode(proof)), format!("v={}", STANDARD.encode(server_signature))))
    }
}

fn sign(key: &[u8], data: &str) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data.as_bytes())
}

fn attribute<'a>(message: &'a str, name: &str) -> Result<&'a str, Exception> {
    message
        .split(',')
        .find_map(|attribute| attribute.strip_prefix(name))
        .ok_or_else(|| exception!("invalid scram message, missing={name}"))
}

#[cfg(test)]
mod tests {
    use super::Scram;

    // the example of RFC 7677
    const SERVER_FIRST: &str = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";

    fn scram() -> Scram {
        Scram { first: "n=user,r=rOprNGfwEbeRWgbNEkqO".to_owned() }
    }

    #[test]
    fn login() {
        let scram = scram();
        assert_eq!(scram.first_message(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let (message, signature) = scram.final_message("pencil", SERVER_FIRST).unwrap();
        assert_eq!(
            message,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        assert_eq!(signature, "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
    }

    #[test]
    fn nonce_is_random() {
        assert_ne!(Scram::new().unwrap().first, Scram::new().unwrap().first);
    }

    #[test]
    fn invalid() {
        let error = |password, server_first| scram().final_message(password, server_first).unwrap_err().message;
        assert_eq!(error("pencil", "r=other,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"), "invalid server nonce");
        assert_eq!(error("pencil", "r=rOprNGfwEbeRWgbNEkqO,i=4096"), "invalid scram message, missing=s=");
        assert_eq!(error("密码", SERVER_FIRST), "password must be ascii");
        scram().final_message("pencil", "r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=0").unwrap_err();
    }
}
