//! Where app secret values persist (PROTOCOL §5.60 "Secret storage").
//!
//! [`AppSecretStore`] is the platform-neutral port: one item per
//! `(appId, name)`. The macOS backend is the Login Keychain (generic
//! password, service [`SERVICE`], account `<appId>/<name>`, not
//! synchronizable, never any authentication UI). The Linux backend
//! (`secret_service`) is the Secret Service on the session bus (default
//! collection, attributes `{ service, appId, name }`, never unlocks or
//! prompts). Every other platform, and every test build, uses
//! [`MemoryOnly`]: always unavailable, so the caller
//! keeps the value in memory only and answers `persisted: false` (the
//! documented fallback). Tests use [`FakeStore`]; CI never touches a real
//! store.

use zeroize::Zeroizing;

/// The credential store service of app secrets.
#[cfg(any(target_os = "macos", target_os = "linux"))]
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
#[cfg(any(target_os = "macos", test))]
pub(crate) fn account(app_id: &str, name: &str) -> String {
    format!("{app_id}/{name}")
}

/// Split an account back into `(appId, name)`.
#[cfg(any(target_os = "macos", test))]
pub(crate) fn split_account(account: &str) -> Option<(String, String)> {
    let (app, name) = account.split_once('/')?;
    (!app.is_empty() && !name.is_empty()).then(|| (app.to_owned(), name.to_owned()))
}

/// No persistent store: every call is unavailable.
#[cfg_attr(
    all(any(target_os = "macos", target_os = "linux"), not(test)),
    expect(
        dead_code,
        reason = "macOS and Linux daemons use their credential store; other platforms use this"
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

/// The daemon's store: the Login Keychain on macOS and the Secret Service
/// on Linux (not in test builds), else [`MemoryOnly`].
pub(crate) fn platform_store() -> std::sync::Arc<dyn AppSecretStore> {
    #[cfg(all(target_os = "macos", not(test)))]
    {
        std::sync::Arc::new(keychain::Keychain)
    }
    #[cfg(all(target_os = "linux", not(test)))]
    {
        std::sync::Arc::new(secret_service::SecretService::session())
    }
    #[cfg(not(all(any(target_os = "macos", target_os = "linux"), not(test))))]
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

#[cfg(target_os = "linux")]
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
