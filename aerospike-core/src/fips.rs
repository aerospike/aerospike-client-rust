// Copyright 2015-2026 Aerospike, Inc.
//
// Portions may be licensed to Aerospike, Inc. under one or more contributor
// license agreements.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations under
// the License.

//! FIPS 140-3 mode: one switch for the whole process, off until
//! `fips::enable` is called. `enable` exists only with the `fips` Cargo
//! feature.
//!
//! In FIPS mode the client runs no bcrypt and no TLS on a crypto provider
//! that is not FIPS:
//!
//! - [`AuthMode::Internal`] is refused when the client is created. Use
//!   `AuthMode::Pki` or `AuthMode::External`.
//! - `create_user` and `change_password` are refused.
//! - A `TlsPolicy` whose config is not FIPS is refused when the client is
//!   created.
//!
//! FIPS mode does not turn TLS on: a client with no TLS policy is allowed.
//!
//! The `fips` feature alone refuses nothing: it compiles the FIPS module in,
//! and the application decides with `fips::enable` whether the process runs
//! in FIPS mode. AWS seed discovery is the one part that follows the build
//! and not the mode: with the `fips` feature its TLS and its request signing
//! are always on the FIPS module.

use crate::errors::{Error, Result};
use crate::policy::AuthMode;
use crate::ResultCode;

#[cfg(feature = "fips")]
static ENABLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Puts this process in FIPS 140-3 mode, for every client made afterwards.
///
/// Call it first in `main`, before any TLS config or client is made. With
/// the `tls` feature it installs the rustls FIPS provider as the process
/// default, so `rustls::ClientConfig::builder()` gives a FIPS config.
///
/// There is no way back: to leave FIPS mode, remove the call and restart.
/// The first call that succeeds logs it at `info` level.
///
/// # Errors
///
/// Fails when another rustls crypto provider that is not FIPS is already
/// installed for the process. Do not install one before this call.
///
/// # Examples
///
/// ```rust,no_run
/// aerospike::fips::enable().expect("FIPS mode");
/// ```
#[cfg(feature = "fips")]
pub fn enable() -> Result<()> {
    #[cfg(feature = "tls")]
    {
        use rustls::crypto::{default_fips_provider, CryptoProvider};

        if CryptoProvider::get_default().is_none() {
            // Losing the race to another thread is settled by the check below.
            let _ = default_fips_provider().install_default();
        }
        if !CryptoProvider::get_default().is_some_and(|provider| provider.fips()) {
            return Err(Error::invalid_argument(
                "FIPS mode not enabled: the rustls crypto provider already installed for this \
                 process is not a FIPS provider",
            ));
        }
    }
    if !ENABLED.swap(true, std::sync::atomic::Ordering::AcqRel) {
        info!("FIPS 140-3 mode is on for this process");
    }
    Ok(())
}

/// Whether `enable` has put this process in FIPS mode.
#[cfg(feature = "fips")]
pub(crate) fn is_enabled() -> bool {
    ENABLED.load(std::sync::atomic::Ordering::Acquire)
}

/// Without the `fips` feature there is no `enable`, and no FIPS mode.
#[cfg(not(feature = "fips"))]
pub(crate) const fn is_enabled() -> bool {
    false
}

/// Internal authentication hashes the password with bcrypt.
pub(crate) fn check_auth_mode(fips: bool, auth_mode: &AuthMode) -> Result<()> {
    if fips && matches!(auth_mode, AuthMode::Internal(..)) {
        return Err(Error::server_error_with_message(
            ResultCode::SecuritySchemeNotSupported,
            "AuthMode::Internal is not allowed in FIPS 140-3 mode: it requires bcrypt, which \
             is not FIPS-approved. Use AuthMode::Pki or AuthMode::External.",
        ));
    }
    Ok(())
}

/// The commands that send the server a new password hash it with bcrypt.
pub(crate) fn check_password_hashing(fips: bool) -> Result<()> {
    if fips {
        return Err(Error::server_error_with_message(
            ResultCode::SecuritySchemeNotSupported,
            "Password hashing is not allowed in FIPS 140-3 mode: it requires bcrypt, which is \
             not FIPS-approved. Only PKI and external users can be used.",
        ));
    }
    Ok(())
}

/// A TLS config has to run on a FIPS crypto provider.
#[cfg(feature = "tls")]
pub(crate) fn check_fips_tls_config(fips: bool, config: &rustls::ClientConfig) -> Result<()> {
    if fips && !config.fips() {
        return Err(Error::invalid_argument(
            "The TLS config is not allowed in FIPS 140-3 mode: it does not use a FIPS crypto \
             provider. Build it with rustls::ClientConfig::builder() after \
             aerospike::fips::enable().",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn internal() -> AuthMode {
        AuthMode::Internal("worker".into(), "secret".into())
    }

    #[test]
    fn fips_mode_refuses_internal_authentication_as_an_unsupported_security_scheme() {
        let err = check_auth_mode(true, &internal()).expect_err("Internal accepted in FIPS mode");
        assert_eq!(err.result_code(), i32::from(u8::from(ResultCode::SecuritySchemeNotSupported)));
        let message = err.to_string();
        assert!(message.contains("AuthMode::Internal") && message.contains("bcrypt"), "{message}");
    }

    #[test]
    fn fips_mode_accepts_every_auth_mode_that_needs_no_bcrypt() {
        for mode in [
            AuthMode::None,
            AuthMode::Pki,
            AuthMode::External("worker".into(), "secret".into()),
            AuthMode::ExternalInsecure("worker".into(), "secret".into()),
        ] {
            check_auth_mode(true, &mode).unwrap_or_else(|err| panic!("{mode:?} refused: {err}"));
        }
    }

    #[test]
    fn internal_authentication_is_accepted_outside_fips_mode() {
        check_auth_mode(false, &internal()).expect("Internal refused outside FIPS mode");
    }

    #[test]
    fn password_hashing_is_refused_in_fips_mode_only() {
        check_password_hashing(false).expect("refused outside FIPS mode");
        let err = check_password_hashing(true).expect_err("accepted in FIPS mode");
        assert_eq!(err.result_code(), i32::from(u8::from(ResultCode::SecuritySchemeNotSupported)));
        assert!(err.to_string().contains("bcrypt"), "{err}");
    }

    #[cfg(feature = "tls")]
    fn config_on(provider: rustls::crypto::CryptoProvider) -> rustls::ClientConfig {
        rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(provider))
            .with_safe_default_protocol_versions()
            .expect("protocol versions")
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth()
    }

    #[cfg(feature = "tls")]
    #[test]
    fn a_tls_config_on_ring_is_refused_in_fips_mode_only() {
        #[allow(deprecated)]
        let ring = config_on(rustls::crypto::ring::default_provider());
        check_fips_tls_config(false, &ring).expect("ring refused outside FIPS mode");
        let err = check_fips_tls_config(true, &ring).expect_err("ring accepted in FIPS mode");
        assert!(err.to_string().contains("FIPS crypto provider"), "{err}");
    }

    #[cfg(all(feature = "tls", feature = "fips"))]
    #[test]
    fn a_tls_config_on_the_fips_provider_is_accepted_in_fips_mode() {
        let fips = config_on(rustls::crypto::default_fips_provider());
        check_fips_tls_config(true, &fips).expect("FIPS config refused in FIPS mode");
    }

    // The provider of a process is set once, and this test sets it to
    // `ring`: no unit test may call `enable` and expect it to succeed. The
    // tests of a successful `enable` are in `tests/fips.rs`.
    #[cfg(all(feature = "tls", feature = "fips"))]
    #[test]
    fn enabling_fips_mode_fails_and_leaves_the_mode_off_when_the_process_provider_is_not_fips() {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();

        let err = enable().expect_err("FIPS mode was enabled on a provider that is not FIPS");
        assert!(matches!(err.kind(), crate::ErrorKind::InvalidArgument), "{err}");
        assert!(err.to_string().contains("not a FIPS provider"), "{err}");
        assert!(!is_enabled(), "the mode was turned on by a call that failed");
    }

    // The FIPS workflow reads the printed version into its run summary.
    #[cfg(feature = "fips")]
    #[test]
    fn the_aws_lc_library_linked_with_the_fips_feature_is_its_fips_module() {
        println!("AWS-LC version: {}", aws_lc_rs::awslc_version());
        aws_lc_rs::try_fips_mode().expect("the linked AWS-LC is not the FIPS module");
    }
}
