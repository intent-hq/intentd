//! Where app secret values persist (PROTOCOL §5.60 "Secret storage").
//!
//! [`AppSecretStore`] is the platform-neutral port: one item per
//! `(appId, name)`. The macOS backend is the Login Keychain (generic
//! password, service [`SERVICE`], account `<appId>/<name>`, not
//! synchronizable, never any authentication UI). The Linux backend
//! (`secret_service`) is the Secret Service on the session bus (default
//! collection, attributes `{ service, appId, name }`, never unlocks or
//! prompts). The Windows backend (`credman`) is the Credential Manager
//! (generic credential, target `intentd:app-secrets:<appId>/<name>`,
//! DPAPI-protected for the daemon user, `CRED_PERSIST_LOCAL_MACHINE`).
//! Every other platform, and every test build, uses [`MemoryOnly`]: always
//! unavailable, so the caller keeps the value in memory only and answers
//! `persisted: false` (the documented fallback). Tests use [`FakeStore`];
//! CI never touches a real store.

use zeroize::Zeroizing;

/// The credential store service of app secrets.
#[cfg(any(
    target_os = "macos",
    all(target_os = "linux", feature = "secret-service")
))]
pub(crate) const SERVICE: &str = "dev.intentapp.intentd.app-secrets";

/// The store is missing, locked or refused the call (display only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unavailable(pub(crate) String);

/// One persistent home for app secret values. Calls block (run them on a
/// blocking thread) and never show UI.
pub(crate) trait AppSecretStore: Send + Sync {
    /// Create or replace the value of `(app_id, name)`.
    fn put(&self, app_id: &str, name: &str, value: &str) -> Result<(), Unavailable>;
    /// The value, or `None` when there is no item.
    fn get(&self, app_id: &str, name: &str) -> Result<Option<Zeroizing<String>>, Unavailable>;
    /// Delete the item; an absent item is `Ok`.
    fn delete(&self, app_id: &str, name: &str) -> Result<(), Unavailable>;
    /// Every `(app_id, name)` item of [`SERVICE`].
    fn list(&self) -> Result<Vec<(String, String)>, Unavailable>;
}

/// The account of an item: `<appId>/<name>` (an app id has no `/`).
#[cfg(any(target_os = "macos", windows, test))]
pub(crate) fn account(app_id: &str, name: &str) -> String {
    format!("{app_id}/{name}")
}

/// Split an account back into `(appId, name)`.
#[cfg(any(target_os = "macos", windows, test))]
pub(crate) fn split_account(account: &str) -> Option<(String, String)> {
    let (app, name) = account.split_once('/')?;
    (!app.is_empty() && !name.is_empty()).then(|| (app.to_owned(), name.to_owned()))
}

/// No persistent store: every call is unavailable.
#[cfg_attr(
    all(
        any(
            target_os = "macos",
            all(target_os = "linux", feature = "secret-service"),
            windows
        ),
        not(test)
    ),
    expect(
        dead_code,
        reason = "macOS, Windows and Linux desktop daemons use their credential store; intentd-server and other platforms use this"
    )
)]
pub(crate) struct MemoryOnly;

impl AppSecretStore for MemoryOnly {
    fn put(&self, _: &str, _: &str, _: &str) -> Result<(), Unavailable> {
        Err(Unavailable("no credential store on this platform".into()))
    }
    fn get(&self, _: &str, _: &str) -> Result<Option<Zeroizing<String>>, Unavailable> {
        Err(Unavailable("no credential store on this platform".into()))
    }
    fn delete(&self, _: &str, _: &str) -> Result<(), Unavailable> {
        Err(Unavailable("no credential store on this platform".into()))
    }
    fn list(&self) -> Result<Vec<(String, String)>, Unavailable> {
        Err(Unavailable("no credential store on this platform".into()))
    }
}

/// The daemon's store: the Login Keychain on macOS, the Secret Service on
/// Linux (with the `secret-service` feature, which only the desktop daemon
/// enables) and the Credential Manager on Windows (not in test builds), else
/// [`MemoryOnly`].
pub(crate) fn platform_store() -> std::sync::Arc<dyn AppSecretStore> {
    #[cfg(all(target_os = "macos", not(test)))]
    {
        std::sync::Arc::new(keychain::Keychain)
    }
    #[cfg(all(target_os = "linux", feature = "secret-service", not(test)))]
    {
        std::sync::Arc::new(secret_service::SecretService::session())
    }
    #[cfg(all(windows, not(test)))]
    {
        std::sync::Arc::new(credman::CredentialManager)
    }
    #[cfg(not(all(
        any(
            target_os = "macos",
            all(target_os = "linux", feature = "secret-service"),
            windows
        ),
        not(test)
    )))]
    {
        std::sync::Arc::new(MemoryOnly)
    }
}

/// In-memory fake for tests: a map plus an availability switch.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct FakeStore {
    pub(crate) items: std::sync::Mutex<std::collections::BTreeMap<(String, String), String>>,
    pub(crate) unavailable: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl FakeStore {
    fn check(&self) -> Result<(), Unavailable> {
        if self.unavailable.load(std::sync::atomic::Ordering::SeqCst) {
            Err(Unavailable("fake store is locked".into()))
        } else {
            Ok(())
        }
    }
    fn items(
        &self,
    ) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<(String, String), String>> {
        self.items
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
impl AppSecretStore for FakeStore {
    fn put(&self, app_id: &str, name: &str, value: &str) -> Result<(), Unavailable> {
        self.check()?;
        self.items()
            .insert((app_id.into(), name.into()), value.into());
        Ok(())
    }
    fn get(&self, app_id: &str, name: &str) -> Result<Option<Zeroizing<String>>, Unavailable> {
        self.check()?;
        Ok(self
            .items()
            .get(&(app_id.into(), name.into()))
            .map(|v| Zeroizing::new(v.clone())))
    }
    fn delete(&self, app_id: &str, name: &str) -> Result<(), Unavailable> {
        self.check()?;
        self.items().remove(&(app_id.into(), name.into()));
        Ok(())
    }
    fn list(&self) -> Result<Vec<(String, String)>, Unavailable> {
        self.check()?;
        Ok(self.items().keys().cloned().collect())
    }
}

#[cfg(all(target_os = "linux", feature = "secret-service"))]
pub(crate) mod secret_service;

#[cfg(target_os = "macos")]
pub(crate) mod keychain {
    //! The macOS Login Keychain backend: generic passwords of [`SERVICE`],
    //! never synchronizable (not iCloud Keychain), and every query asks
    //! the Security framework to fail instead of showing authentication UI
    //! (`kSecUseAuthenticationUIFail`).

    use core_foundation::base::{TCFType, ToVoid};
    use core_foundation::boolean::CFBoolean;
    use core_foundation::data::CFData;
    use core_foundation::dictionary::{CFDictionary, CFMutableDictionary};
    use core_foundation::string::{CFString, CFStringRef};
    use security_framework_sys::base::{errSecItemNotFound, errSecSuccess};
    use security_framework_sys::item::{
        kSecAttrAccount, kSecAttrService, kSecAttrSynchronizable, kSecClass,
        kSecClassGenericPassword, kSecMatchLimit, kSecMatchLimitAll, kSecReturnAttributes,
        kSecReturnData, kSecUseAuthenticationUI, kSecValueData,
    };
    use security_framework_sys::keychain_item::{
        SecItemAdd, SecItemCopyMatching, SecItemDelete, SecItemUpdate,
    };
    use zeroize::Zeroizing;

    use super::{account, split_account, AppSecretStore, Unavailable, SERVICE};

    #[link(name = "Security", kind = "framework")]
    extern "C" {
        static kSecUseAuthenticationUIFail: CFStringRef;
    }

    pub(crate) struct Keychain;

    fn key(k: CFStringRef) -> CFString {
        // SAFETY: the Security framework constants are static CFStrings.
        unsafe { CFString::wrap_under_get_rule(k) }
    }

    /// The base query of one item (or, with `account: None`, the service).
    /// `no_ui` adds `kSecUseAuthenticationUIFail` (not valid on an add).
    fn query(
        account: Option<&str>,
        no_ui: bool,
    ) -> CFMutableDictionary<CFString, core_foundation::base::CFType> {
        let mut q = CFMutableDictionary::new();
        // SAFETY: as in `key`.
        let class = unsafe { CFString::wrap_under_get_rule(kSecClassGenericPassword) };
        q.set(key(unsafe { kSecClass }), class.as_CFType());
        q.set(
            key(unsafe { kSecAttrService }),
            CFString::new(SERVICE).as_CFType(),
        );
        if let Some(a) = account {
            q.set(
                key(unsafe { kSecAttrAccount }),
                CFString::new(a).as_CFType(),
            );
        }
        q.set(
            key(unsafe { kSecAttrSynchronizable }),
            CFBoolean::false_value().as_CFType(),
        );
        if no_ui {
            // SAFETY: a static CFString exported by the Security framework.
            let fail = unsafe { CFString::wrap_under_get_rule(kSecUseAuthenticationUIFail) };
            q.set(key(unsafe { kSecUseAuthenticationUI }), fail.as_CFType());
        }
        q
    }

    fn unavailable(op: &str, status: i32) -> Unavailable {
        Unavailable(format!("keychain {op} failed (OSStatus {status})"))
    }

    impl AppSecretStore for Keychain {
        fn put(&self, app_id: &str, name: &str, value: &str) -> Result<(), Unavailable> {
            let acct = account(app_id, name);
            let data = CFData::from_buffer(value.as_bytes());
            let q = query(Some(&acct), true);
            let mut attrs = CFMutableDictionary::<CFString, core_foundation::base::CFType>::new();
            attrs.set(key(unsafe { kSecValueData }), data.as_CFType());
            // SAFETY: both dictionaries are valid CF objects for the call.
            let status =
                unsafe { SecItemUpdate(q.as_concrete_TypeRef(), attrs.as_concrete_TypeRef()) };
            if status == errSecSuccess {
                return Ok(());
            }
            if status != errSecItemNotFound {
                return Err(unavailable("update", status));
            }
            let mut add = query(Some(&acct), false);
            add.set(key(unsafe { kSecValueData }), data.as_CFType());
            // SAFETY: a valid attribute dictionary; no result is requested.
            let status = unsafe { SecItemAdd(add.as_concrete_TypeRef(), std::ptr::null_mut()) };
            if status == errSecSuccess {
                Ok(())
            } else {
                Err(unavailable("add", status))
            }
        }

        fn get(&self, app_id: &str, name: &str) -> Result<Option<Zeroizing<String>>, Unavailable> {
            let mut q = query(Some(&account(app_id, name)), true);
            q.set(
                key(unsafe { kSecReturnData }),
                CFBoolean::true_value().as_CFType(),
            );
            let mut out: core_foundation::base::CFTypeRef = std::ptr::null();
            // SAFETY: a valid query; `out` receives a +1 CFData on success.
            let status = unsafe { SecItemCopyMatching(q.as_concrete_TypeRef(), &raw mut out) };
            if status == errSecItemNotFound {
                return Ok(None);
            }
            if status != errSecSuccess || out.is_null() {
                return Err(unavailable("read", status));
            }
            // SAFETY: kSecReturnData alone returns one CFData, owned by us.
            let data = unsafe { CFData::wrap_under_create_rule(out.cast()) };
            String::from_utf8(data.bytes().to_vec())
                .map(|s| Some(Zeroizing::new(s)))
                .map_err(|_| Unavailable("keychain item is not UTF-8".into()))
        }

        fn delete(&self, app_id: &str, name: &str) -> Result<(), Unavailable> {
            let q = query(Some(&account(app_id, name)), true);
            // SAFETY: a valid query dictionary.
            let status = unsafe { SecItemDelete(q.as_concrete_TypeRef()) };
            if status == errSecSuccess || status == errSecItemNotFound {
                Ok(())
            } else {
                Err(unavailable("delete", status))
            }
        }

        fn list(&self) -> Result<Vec<(String, String)>, Unavailable> {
            let mut q = query(None, true);
            q.set(
                key(unsafe { kSecReturnAttributes }),
                CFBoolean::true_value().as_CFType(),
            );
            // SAFETY: as in `key`.
            let all = unsafe { CFString::wrap_under_get_rule(kSecMatchLimitAll) };
            q.set(key(unsafe { kSecMatchLimit }), all.as_CFType());
            let mut out: core_foundation::base::CFTypeRef = std::ptr::null();
            // SAFETY: a valid query; `out` receives a +1 CFArray on success.
            let status = unsafe { SecItemCopyMatching(q.as_concrete_TypeRef(), &raw mut out) };
            if status == errSecItemNotFound {
                return Ok(Vec::new());
            }
            if status != errSecSuccess || out.is_null() {
                return Err(unavailable("list", status));
            }
            // SAFETY: kSecMatchLimitAll with attributes returns a CFArray of
            // CFDictionary, owned by us.
            let items: core_foundation::array::CFArray<CFDictionary> =
                unsafe { core_foundation::array::CFArray::wrap_under_create_rule(out.cast()) };
            let acct_key = key(unsafe { kSecAttrAccount });
            let mut found = Vec::new();
            for item in items.iter() {
                let Some(v) = item.find(acct_key.to_void()) else {
                    continue;
                };
                // SAFETY: the account attribute is a CFString.
                let s = unsafe { CFString::wrap_under_get_rule((*v).cast()) }.to_string();
                if let Some(pair) = split_account(&s) {
                    found.push(pair);
                }
            }
            found.sort();
            Ok(found)
        }
    }

    /// Round-trips the real Login Keychain. Manual only: run on a Mac with
    /// `cargo test -p intent-services --lib real_keychain -- --ignored`.
    #[test]
    #[ignore = "touches the real macOS Login Keychain; run by hand"]
    fn real_keychain_round_trip() {
        let k = Keychain;
        let app = format!("intentd-test-{}", uuid::Uuid::new_v4().simple());
        assert_eq!(k.get(&app, "T").unwrap(), None);
        k.put(&app, "T", "v1").unwrap();
        k.put(&app, "T", "v2").unwrap();
        assert_eq!(
            k.get(&app, "T").unwrap().as_deref().map(String::as_str),
            Some("v2")
        );
        assert!(k.list().unwrap().contains(&(app.clone(), "T".to_owned())));
        k.delete(&app, "T").unwrap();
        k.delete(&app, "T").unwrap();
        assert_eq!(k.get(&app, "T").unwrap(), None);
    }
}

#[cfg(windows)]
pub(crate) mod credman {
    //! The Windows Credential Manager backend: generic credentials whose
    //! target is [`TARGET_PREFIX`]`<appId>/<name>`. The blob is the UTF-8
    //! value; Windows protects it with DPAPI for the daemon user. The
    //! credential API never shows UI. A value longer than
    //! `CRED_MAX_CREDENTIAL_BLOB_SIZE` (2560 bytes) is unavailable, so the
    //! caller keeps it in memory (§5.60 "Secret storage", "Size").

    use std::ptr::null_mut;

    use windows_sys::Win32::Foundation::{GetLastError, ERROR_NOT_FOUND};
    use windows_sys::Win32::Security::Credentials::{
        CredDeleteW, CredEnumerateW, CredFree, CredReadW, CredWriteW, CREDENTIALW,
        CRED_MAX_CREDENTIAL_BLOB_SIZE, CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC,
    };
    use zeroize::{Zeroize as _, Zeroizing};

    use super::{account, split_account, AppSecretStore, Unavailable};

    /// The target prefix of every app secret credential.
    pub(crate) const TARGET_PREFIX: &str = "intentd:app-secrets:";

    pub(crate) struct CredentialManager;

    /// A NUL-terminated UTF-16 string.
    fn wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    fn target(app_id: &str, name: &str) -> Vec<u16> {
        wide(&format!("{TARGET_PREFIX}{}", account(app_id, name)))
    }

    fn unavailable(op: &str) -> Unavailable {
        // SAFETY: reads the calling thread's last error.
        let code = unsafe { GetLastError() };
        Unavailable(format!("credential {op} failed (Win32 error {code})"))
    }

    fn not_found() -> bool {
        // SAFETY: reads the calling thread's last error.
        unsafe { GetLastError() == ERROR_NOT_FOUND }
    }

    /// A NUL-terminated UTF-16 string owned by the credential API.
    ///
    /// # Safety
    /// `p` is null or points to a NUL-terminated UTF-16 string.
    unsafe fn from_wide(p: *const u16) -> Option<String> {
        if p.is_null() {
            return None;
        }
        let mut len = 0;
        // SAFETY: the caller guarantees a NUL terminator.
        while unsafe { *p.add(len) } != 0 {
            len += 1;
        }
        // SAFETY: `len` units before the terminator are readable.
        String::from_utf16(unsafe { std::slice::from_raw_parts(p, len) }).ok()
    }

    impl AppSecretStore for CredentialManager {
        fn put(&self, app_id: &str, name: &str, value: &str) -> Result<(), Unavailable> {
            if value.len() > CRED_MAX_CREDENTIAL_BLOB_SIZE as usize {
                return Err(Unavailable(format!(
                    "the value is larger than a Windows credential holds \
                     ({CRED_MAX_CREDENTIAL_BLOB_SIZE} bytes)"
                )));
            }
            let mut target = target(app_id, name);
            let mut user = wide(&account(app_id, name));
            let mut blob = Zeroizing::new(value.as_bytes().to_vec());
            let cred = CREDENTIALW {
                Type: CRED_TYPE_GENERIC,
                TargetName: target.as_mut_ptr(),
                CredentialBlobSize: u32::try_from(blob.len()).expect("checked above"),
                CredentialBlob: blob.as_mut_ptr(),
                Persist: CRED_PERSIST_LOCAL_MACHINE,
                UserName: user.as_mut_ptr(),
                ..CREDENTIALW::default()
            };
            // SAFETY: every pointer in `cred` refers to a live local buffer.
            if unsafe { CredWriteW(&raw const cred, 0) } == 0 {
                return Err(unavailable("write"));
            }
            Ok(())
        }

        fn get(&self, app_id: &str, name: &str) -> Result<Option<Zeroizing<String>>, Unavailable> {
            let target = target(app_id, name);
            let mut cred: *mut CREDENTIALW = null_mut();
            // SAFETY: a NUL-terminated target; `cred` receives an allocation
            // of the credential API on success.
            if unsafe { CredReadW(target.as_ptr(), CRED_TYPE_GENERIC, 0, &raw mut cred) } == 0 {
                if not_found() {
                    return Ok(None);
                }
                return Err(unavailable("read"));
            }
            // SAFETY: a successful CredReadW returns one valid CREDENTIALW
            // whose blob has CredentialBlobSize bytes; it is ours to free.
            let bytes = unsafe {
                let c = &*cred;
                let blob = if c.CredentialBlob.is_null() || c.CredentialBlobSize == 0 {
                    &mut [][..]
                } else {
                    std::slice::from_raw_parts_mut(c.CredentialBlob, c.CredentialBlobSize as usize)
                };
                let copy = Zeroizing::new(blob.to_vec());
                blob.zeroize();
                CredFree(cred.cast());
                copy
            };
            String::from_utf8(bytes.to_vec())
                .map(|s| Some(Zeroizing::new(s)))
                .map_err(|_| Unavailable("credential is not UTF-8".into()))
        }

        fn delete(&self, app_id: &str, name: &str) -> Result<(), Unavailable> {
            let target = target(app_id, name);
            // SAFETY: a NUL-terminated target.
            if unsafe { CredDeleteW(target.as_ptr(), CRED_TYPE_GENERIC, 0) } == 0 && !not_found() {
                return Err(unavailable("delete"));
            }
            Ok(())
        }

        fn list(&self) -> Result<Vec<(String, String)>, Unavailable> {
            let filter = wide(&format!("{TARGET_PREFIX}*"));
            let mut count = 0u32;
            let mut creds: *mut *mut CREDENTIALW = null_mut();
            // SAFETY: a NUL-terminated filter; `creds` receives an array of
            // `count` credential pointers on success.
            if unsafe { CredEnumerateW(filter.as_ptr(), 0, &raw mut count, &raw mut creds) } == 0 {
                if not_found() {
                    return Ok(Vec::new());
                }
                return Err(unavailable("list"));
            }
            let mut found = Vec::new();
            for i in 0..count as usize {
                // SAFETY: `creds` holds `count` valid credential pointers.
                let target = unsafe { from_wide((**creds.add(i)).TargetName) };
                if let Some(pair) = target
                    .as_deref()
                    .and_then(|t| t.strip_prefix(TARGET_PREFIX))
                    .and_then(split_account)
                {
                    found.push(pair);
                }
            }
            // SAFETY: the array came from CredEnumerateW and is freed once.
            unsafe { CredFree(creds.cast_const().cast()) };
            found.sort();
            Ok(found)
        }
    }

    #[test]
    fn an_oversized_value_is_unavailable_before_any_store_call() {
        let e = CredentialManager
            .put("intentd-test-never-written", "T", &"x".repeat(2561))
            .unwrap_err();
        assert!(e.0.contains("2560"), "{e:?}");
    }

    /// Round-trips the real Credential Manager. Manual only: run on
    /// Windows with
    /// `cargo test -p intent-services --lib real_credential_manager -- --ignored`.
    #[test]
    #[ignore = "touches the real Windows Credential Manager; run by hand"]
    fn real_credential_manager_round_trip() {
        let c = CredentialManager;
        let app = format!("intentd-test-{}", uuid::Uuid::new_v4().simple());
        assert_eq!(c.get(&app, "T").unwrap(), None);
        c.put(&app, "T", "v1").unwrap();
        c.put(&app, "T", "v2").unwrap();
        assert_eq!(
            c.get(&app, "T").unwrap().as_deref().map(String::as_str),
            Some("v2")
        );
        assert!(c.list().unwrap().contains(&(app.clone(), "T".to_owned())));
        assert!(c.put(&app, "BIG", &"x".repeat(2561)).is_err());
        c.put(&app, "MAX", &"x".repeat(2560)).unwrap();
        assert_eq!(c.get(&app, "MAX").unwrap().unwrap().len(), 2560);
        c.delete(&app, "MAX").unwrap();
        c.delete(&app, "T").unwrap();
        c.delete(&app, "T").unwrap();
        assert_eq!(c.get(&app, "T").unwrap(), None);
        assert!(!c.list().unwrap().iter().any(|(a, _)| *a == app));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounts_split_back() {
        assert_eq!(account("my-app", "TOKEN"), "my-app/TOKEN");
        assert_eq!(
            split_account("my-app/TOKEN"),
            Some(("my-app".into(), "TOKEN".into()))
        );
        assert_eq!(split_account("nope"), None);
        assert!(MemoryOnly.put("a", "b", "c").is_err());
    }
}
