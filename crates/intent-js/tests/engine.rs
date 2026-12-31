//! Behaviour tests for the [`intent_js`] spike.
//!
//! Together these exercises cover the acceptance criteria in the WSAPI-1
//! task note: happy path, thrown JS error surfaced as `Err`, infinite-loop
//! interrupted by the wall-clock timeout, pending-promise timeout, and
//! per-execution isolation of globals.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use intent_js::{eval, BoxFuture, EvalOptions, HostFn, JsError, DEFAULT_MEMORY_LIMIT_BYTES};

fn short_opts(ms: u64) -> EvalOptions {
    EvalOptions {
        timeout: Duration::from_millis(ms),
        memory_limit_bytes: None,
        ..EvalOptions::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn happy_path_returns_json() {
    let out = eval(
        "return { hello: 'world', n: 1 + 2 };",
        &EvalOptions::default(),
        None,
    )
    .await
    .expect("happy path succeeds");
    assert_eq!(out["hello"], "world");
    assert_eq!(out["n"], 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returned_undefined_maps_to_null() {
    let out = eval("/* no return */", &EvalOptions::default(), None)
        .await
        .expect("no-return should succeed");
    assert!(out.is_null(), "expected null, got {out}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thrown_js_error_is_returned_as_err() {
    let err = eval("throw new Error('boom');", &EvalOptions::default(), None)
        .await
        .expect_err("throw should error");
    match err {
        JsError::Runtime(msg) => assert!(msg.contains("boom"), "got: {msg}"),
        other => panic!("expected Runtime, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hot_loop_is_killed_by_timeout() {
    // Test-level fail-safe: if the interrupt handler regresses, the test must
    // fail fast rather than hang CI on the very mechanism under test.
    let err = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        eval("while (true) {}", &short_opts(150), None),
    )
    .await
    .expect("fail-safe: eval must return before the test-level timeout")
    .expect_err("hot loop should timeout");
    // The 150 ms budget, not some other limit, ended the loop.
    assert!(matches!(err, JsError::Timeout { ms: 150 }), "got {err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_promise_is_killed_by_timeout() {
    let host: HostFn = Arc::new(
        |_arg| -> BoxFuture<'static, Result<serde_json::Value, String>> {
            Box::pin(async move {
                // Sleep far longer than the wall clock — the outer timeout must
                // still reclaim control.
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(serde_json::json!(null))
            })
        },
    );
    // Test-level fail-safe: if the outer timeout regresses, the 30 s host
    // sleep must not hang CI on the very mechanism under test.
    let err = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        eval("return await host(null);", &short_opts(150), Some(host)),
    )
    .await
    .expect("fail-safe: eval must return before the test-level timeout")
    .expect_err("pending await should timeout");
    // The 150 ms budget, not the 30 s host sleep, ended the eval.
    assert!(matches!(err, JsError::Timeout { ms: 150 }), "got {err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlarge_timeout_errors_instead_of_panicking() {
    // A pathological budget must be rejected up front (`Instant` overflow),
    // not panic inside `Instant + Duration` / `Duration + Duration`.
    let opts = EvalOptions {
        timeout: Duration::MAX,
        memory_limit_bytes: None,
        ..EvalOptions::default()
    };
    let err = eval("return 1;", &opts, None)
        .await
        .expect_err("overlarge timeout should be rejected");
    match err {
        JsError::Engine(msg) => assert!(msg.contains("overflow"), "got: {msg}"),
        other => panic!("expected Engine, got {other:?}"),
    }
}

#[test]
fn default_memory_limit_is_capped() {
    // Untrusted-ish agent code must not run with unlimited memory by default;
    // `None` (unlimited) is only reachable by explicit opt-out.
    assert_eq!(
        EvalOptions::default().memory_limit_bytes,
        Some(DEFAULT_MEMORY_LIMIT_BYTES)
    );
    assert_eq!(DEFAULT_MEMORY_LIMIT_BYTES, 64 * 1024 * 1024);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_hog_is_killed_by_default_limit() {
    // Repeated string doubling blows past the 64 MB default cap within a few
    // dozen iterations — long before the 30 s wall-clock budget.
    // Test-level fail-safe: if the memory cap regresses, the hog loop would
    // otherwise run until the 30 s wall clock — fail fast instead.
    let err = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        eval(
            "let s = 'x'; while (true) { s += s; } return s.length;",
            &EvalOptions::default(),
            None,
        ),
    )
    .await
    .expect("fail-safe: eval must return before the test-level timeout")
    .expect_err("memory hog must be rejected by the default cap");
    // A Runtime error, not Timeout: the cap tripped before the wall clock.
    assert!(matches!(err, JsError::Runtime(_)), "got {err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sequential_evals_do_not_share_globals() {
    let first = eval(
        "globalThis.__leak = 'from first call'; return globalThis.__leak;",
        &EvalOptions::default(),
        None,
    )
    .await
    .expect("first eval");
    assert_eq!(first, "from first call");

    let second = eval(
        "return typeof globalThis.__leak;",
        &EvalOptions::default(),
        None,
    )
    .await
    .expect("second eval");
    assert_eq!(
        second, "undefined",
        "state must not leak across calls, got {second}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_host_call_returns_json_from_tokio_future() {
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_for_host = counter.clone();
    let host: HostFn = Arc::new(move |arg| {
        let counter = counter_for_host.clone();
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            let n = counter.fetch_add(1, Ordering::SeqCst) as u64;
            Ok(serde_json::json!({ "echo": arg, "call": n }))
        })
    });

    let out = eval(
        "const a = await host({ n: 41 }); const b = await host('x'); return [a, b];",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("async host call succeeds");
    assert_eq!(out[0]["echo"]["n"], 41);
    assert_eq!(out[0]["call"], 0);
    assert_eq!(out[1]["echo"], "x");
    assert_eq!(out[1]["call"], 1);
    assert_eq!(counter.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_error_surfaces_as_js_error() {
    let host: HostFn = Arc::new(|_| Box::pin(async { Err("no thanks".to_string()) }));
    let err = eval(
        "try { await host(null); return 'unreachable'; } catch (e) { throw new Error('caught:' + e.message); }",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect_err("host rejection should propagate");
    match err {
        JsError::Runtime(msg) => {
            assert!(msg.contains("caught:no thanks"), "got: {msg}");
        }
        other => panic!("expected Runtime, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_json_serializable_return_throws() {
    let err = eval("return () => 1;", &EvalOptions::default(), None)
        .await
        .expect_err("returning a function must fail");
    match err {
        JsError::Runtime(msg) => assert!(
            msg.contains("JSON-serializable") || msg.contains("TypeError"),
            "expected serialization error, got: {msg}"
        ),
        other => panic!("expected Runtime, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_raw_is_removed_from_globals() {
    let host: HostFn = Arc::new(|_| Box::pin(async { Ok(serde_json::json!(1)) }));
    let out = eval(
        "return typeof globalThis.__hostRaw;",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("eval succeeds");
    assert_eq!(out, "undefined", "raw bridge must not leak onto globalThis");
}

/// WSAPI-1 hardening (a), observable: the happy-path host round-trip must not
/// silently coerce a well-formed argument to `null`. The Rust-side parse
/// guard converts a malformed argument into an explicit engine-tagged error
/// frame, but there is no user-reachable code path that produces malformed
/// JSON (the bridge JS wrapper always `JSON.stringify`s the argument first);
/// the negative branch is defence-in-depth against a future regression.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_argument_round_trips_without_silent_null_coercion() {
    let host: HostFn = Arc::new(|arg| Box::pin(async move { Ok(arg) }));
    let out = eval(
        "return await host({ v: 42 });",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("host echo must succeed");
    assert_eq!(out["v"], 42, "no silent null coercion on the happy path");
}

/// WSAPI-1 hardening (b), observable: the internal result envelope has exactly
/// two documented shapes (`{kind:"undefined"}` and `{kind:"value","json":…}`).
/// A malformed or unknown envelope now surfaces as `JsError::Engine`, not
/// `Runtime`; the wrapper is fixed so neither case is user-reachable, but
/// this test asserts the two documented shapes still round-trip cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn value_envelope_round_trips_and_undefined_maps_to_null() {
    let none = eval("return undefined;", &EvalOptions::default(), None)
        .await
        .expect("undefined return must succeed");
    assert!(none.is_null(), "undefined must map to null envelope");
    let some = eval("return { a: 1 };", &EvalOptions::default(), None)
        .await
        .expect("value return must succeed");
    assert_eq!(some["a"], 1, "value envelope must round-trip");
}

#[tokio::test]
async fn cancellation_interrupts_non_yielding_javascript() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let cancelled = Arc::new(AtomicBool::new(false));
    let signal = cancelled.clone();
    let cancel = std::thread::spawn(move || {
        // timing-guard: cancel from outside the runtime while synchronous JS spins, before its 500ms deadline
        std::thread::sleep(Duration::from_millis(50));
        signal.store(true, Ordering::Relaxed);
    });
    let error = intent_js::eval_with_cancellation("for (;;) {}", &short_opts(500), None, cancelled)
        .await
        .unwrap_err();
    cancel.join().unwrap();
    assert!(
        matches!(error, JsError::Runtime(ref text) if text.contains("cancelled")),
        "expected cancellation, got {error}"
    );
}

#[tokio::test]
async fn cancellation_flag_preserves_success_when_open() {
    let result = intent_js::eval_with_cancellation(
        "return 42",
        &short_opts(500),
        None,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
    .await
    .unwrap();
    assert_eq!(result, serde_json::json!(42));
}

/// Host replies are built as JS values directly (intent-hq/intent#7688);
/// they must keep `JSON.parse` semantics: `__proto__` stays an own data key,
/// nested values and numbers round-trip.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_reply_keeps_json_parse_semantics() {
    let host: HostFn = Arc::new(|_| {
        Box::pin(async {
            Ok(serde_json::json!({
                "__proto__": { "polluted": true },
                "nested": [1, 2.5, -3, 4_294_967_296_i64, null, true, "é"],
            }))
        })
    });
    let out = eval(
        "const r = await host(null); \
         return { own: Object.keys(r), proto: Object.getPrototypeOf(r) === Object.prototype, \
                  polluted: r.polluted === undefined ? null : r.polluted, \
                  key: r['__proto__'], nested: r.nested };",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("host reply builds");
    assert_eq!(out["own"], serde_json::json!(["__proto__", "nested"]));
    assert_eq!(out["proto"], serde_json::json!(true));
    assert_eq!(out["polluted"], serde_json::Value::Null);
    assert_eq!(out["key"], serde_json::json!({ "polluted": true }));
    assert_eq!(
        out["nested"],
        serde_json::json!([1, 2.5, -3, 4_294_967_296_i64, null, true, "é"])
    );
}

/// A reply too large for the memory limit rejects the host promise with a
/// bounded, catchable error that says a write may already have applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_host_reply_rejects_with_bounded_error() {
    let host: HostFn =
        Arc::new(|_| Box::pin(async { Ok(serde_json::json!({ "big": "€".repeat(4_000_000) })) }));
    let opts = EvalOptions {
        timeout: Duration::from_secs(10),
        memory_limit_bytes: Some(4 * 1024 * 1024),
        ..EvalOptions::default()
    };
    let out = eval(
        "try { await host(null); return 'unreachable'; } catch (e) { return String(e.message); }",
        &opts,
        Some(host),
    )
    .await
    .expect("rejection is catchable");
    let msg = out.as_str().expect("message string");
    assert!(
        msg.contains("does not fit in the script memory limit")
            && msg.contains("may already have been applied"),
        "got: {msg}"
    );
    assert!(msg.len() < 300, "error must be bounded: {msg}");
}

/// Setters a script installs on `Array.prototype` / `Object.prototype` must
/// not run while a host reply is built: elements and keys are own data
/// properties, exactly as `JSON.parse` would create them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_reply_ignores_prototype_setters() {
    let host: HostFn =
        Arc::new(|_| Box::pin(async { Ok(serde_json::json!({ "items": ["a", "b"], "ok": 1 })) }));
    let out = eval(
        "globalThis.hits = 0; \
         Object.defineProperty(Array.prototype, '0', { set() { hits++; }, configurable: true }); \
         Object.defineProperty(Array.prototype, '1', { set() { throw new Error('trap'); }, configurable: true }); \
         Object.defineProperty(Object.prototype, 'items', { set() { hits++; }, configurable: true }); \
         const r = await host(null); \
         const seen = { items: [r.items[0], r.items[1]], len: r.items.length, own: Object.keys(r), hits }; \
         delete Array.prototype[0]; delete Array.prototype[1]; delete Object.prototype.items; \
         return seen;",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("host reply builds despite prototype setters");
    assert_eq!(out["items"], serde_json::json!(["a", "b"]));
    assert_eq!(out["len"], serde_json::json!(2));
    assert_eq!(out["own"], serde_json::json!(["items", "ok"]));
    assert_eq!(out["hits"], serde_json::json!(0));
}

/// Replies nested deeper than `serde_json`'s parser recursion limit still
/// arrive, as they did with the previous `JSON.parse` path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deeply_nested_host_reply_still_round_trips() {
    let host: HostFn = Arc::new(|_| {
        Box::pin(async {
            let mut v = serde_json::json!("leaf");
            for _ in 0..200 {
                v = serde_json::json!([v]);
            }
            Ok(v)
        })
    });
    let out = eval(
        "let v = await host(null); let d = 0; while (Array.isArray(v)) { v = v[0]; d++; } return [d, v];",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("deep reply round-trips");
    assert_eq!(out, serde_json::json!([200, "leaf"]));
}

/// Numbers reach JS as the host's exact `f64` (no text round-trip through a
/// non-round-trip float parser).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_reply_numbers_keep_exact_f64() {
    let tiny = 1.079_014_325_864_572_3e-180_f64;
    let host: HostFn =
        Arc::new(move |_| Box::pin(async move { Ok(serde_json::json!([tiny, 0.1, -0.0])) }));
    let out = eval(
        "const r = await host(null); \
         return [r[0] === 1.0790143258645723e-180, r[1] === 0.1, Object.is(r[2], -0)];",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("numbers round-trip");
    assert_eq!(out, serde_json::json!([true, true, true]));
}

/// A deeply nested reply that does not fit still rejects with the bounded
/// message (no unlabelled raw out-of-memory).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deep_oversized_host_reply_rejects_with_bounded_error() {
    let host: HostFn = Arc::new(|_| {
        Box::pin(async {
            let mut v = serde_json::json!("€".repeat(4_000_000));
            for _ in 0..200 {
                v = serde_json::json!([v]);
            }
            Ok(v)
        })
    });
    let opts = EvalOptions {
        timeout: Duration::from_secs(10),
        memory_limit_bytes: Some(4 * 1024 * 1024),
        ..EvalOptions::default()
    };
    let out = eval(
        "try { await host(null); return 'unreachable'; } catch (e) { return String(e.message); }",
        &opts,
        Some(host),
    )
    .await
    .expect("rejection is catchable");
    let msg = out.as_str().expect("message string");
    assert!(
        msg.contains("does not fit in the script memory limit")
            && msg.contains("may already have been applied"),
        "got: {msg}"
    );
}

/// A `then` a script installs on `Object.prototype` must not intercept the
/// private reply envelope during promise resolution, for values, errors, or
/// the oversized-reply frame; user value objects still inherit normally.
/// (Returning a user object from the async `host` wrapper reads its `then`
/// exactly as before this change, so that case is not asserted here.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_reply_envelope_ignores_inherited_then() {
    let host: HostFn = Arc::new(|arg| {
        Box::pin(async move {
            match arg.as_str() {
                Some("err") => Err("host said no".to_string()),
                Some("obj") => Ok(serde_json::json!({ "k": 1 })),
                _ => Ok(serde_json::json!(42)),
            }
        })
    });
    let out = eval(
        "Object.defineProperty(Object.prototype, 'then', { \
             get() { throw new Error('inherited then intercepted'); }, configurable: true }); \
         const n = await host(null); \
         let e; try { await host('err'); } catch (x) { e = String(x.message); } \
         delete Object.prototype.then; \
         const o = await host('obj'); \
         return [n, e, o.k, Object.getPrototypeOf(o) === Object.prototype];",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("replies are delivered despite an inherited then");
    assert_eq!(out, serde_json::json!([42, "host said no", 1, true]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_reply_frame_ignores_inherited_then() {
    let host: HostFn =
        Arc::new(|_| Box::pin(async { Ok(serde_json::json!({ "big": "€".repeat(4_000_000) })) }));
    let opts = EvalOptions {
        timeout: Duration::from_secs(10),
        memory_limit_bytes: Some(4 * 1024 * 1024),
        ..EvalOptions::default()
    };
    let out = eval(
        "Object.defineProperty(Object.prototype, 'then', { \
             get() { throw new Error('inherited then intercepted'); }, configurable: true }); \
         let m; try { await host(null); m = 'unreachable'; } catch (e) { m = String(e.message); } \
         delete Object.prototype.then; return m;",
        &opts,
        Some(host),
    )
    .await
    .expect("rejection is catchable");
    let msg = out.as_str().expect("message string");
    assert!(
        msg.contains("does not fit in the script memory limit"),
        "got: {msg}"
    );
}

/// Same as above with a callable inherited `then` that would substitute the
/// envelope: primitive and error replies still arrive untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_reply_envelope_ignores_inherited_callable_then() {
    let host: HostFn = Arc::new(|arg| {
        Box::pin(async move {
            match arg.as_str() {
                Some("err") => Err("host said no".to_string()),
                _ => Ok(serde_json::json!(42)),
            }
        })
    });
    let out = eval(
        "Object.prototype.then = function (resolve) { resolve('hijacked'); }; \
         const n = await host(null); \
         let e; try { await host('err'); } catch (x) { e = String(x.message); } \
         delete Object.prototype.then; \
         return [n, e];",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("replies are delivered despite a callable inherited then");
    assert_eq!(out, serde_json::json!([42, "host said no"]));
}

/// Object *values* keep `JSON.parse` semantics (they inherit
/// `Object.prototype`), so returning one from the async `host` wrapper
/// resolves through its inherited `then` exactly as it did when the reply
/// was parsed in JS. This pins that unchanged behavior.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_reply_value_resolution_is_unchanged() {
    let host: HostFn = Arc::new(|_| Box::pin(async { Ok(serde_json::json!({ "k": 1 })) }));
    let out = eval(
        "Object.defineProperty(Object.prototype, 'then', { \
             get() { throw new Error('value then'); }, configurable: true }); \
         let m; try { await host(null); m = 'resolved'; } catch (e) { m = String(e.message); } \
         delete Object.prototype.then; \
         const o = await host(null); \
         return [m, o.k, Object.getPrototypeOf(o) === Object.prototype];",
        &EvalOptions::default(),
        Some(host),
    )
    .await
    .expect("object value round-trips");
    assert_eq!(out, serde_json::json!(["value then", 1, true]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_continuation_hot_loop_is_killed_by_timeout() {
    let host: HostFn = Arc::new(|_| Box::pin(async { Ok(serde_json::json!(null)) }));
    let err = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        eval(
            "await host(null); while (true) {}",
            &short_opts(150),
            Some(host),
        ),
    )
    .await
    .expect("fail-safe: eval must return before the test-level timeout")
    .expect_err("async continuation hot loop should timeout");
    assert!(matches!(err, JsError::Timeout { ms: 150 }), "got {err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_microtask_exception_surfaces_as_runtime_error() {
    let err = eval(
        "queueMicrotask(() => { throw new Error('microtask boom'); }); return await Promise.resolve(1);",
        &EvalOptions::default(),
        None,
    )
    .await
    .expect_err("throwing microtask should surface as an error");
    match err {
        JsError::Runtime(msg) => {
            assert!(
                msg.contains("microtask boom"),
                "expected JS error message, got: {msg}"
            );
            assert!(
                !msg.contains("a queued job threw an exception"),
                "must extract JS exception instead of generic JobError text, got: {msg}"
            );
        }
        other => panic!("expected Runtime, got {other:?}"),
    }

    let raw_err = eval(
        "queueMicrotask(() => { throw 'raw microtask value'; }); return await Promise.resolve(1);",
        &EvalOptions::default(),
        None,
    )
    .await
    .expect_err("non-Error throwing microtask should surface as an error");
    match raw_err {
        JsError::Runtime(msg) => {
            assert!(
                msg.contains("raw microtask value"),
                "expected JS thrown value, got: {msg}"
            );
        }
        other => panic!("expected Runtime, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_microtask_exception_does_not_wait_on_pending_host_call() {
    let host: HostFn = Arc::new(|_| {
        Box::pin(async { std::future::pending::<Result<serde_json::Value, String>>().await })
    });
    let err = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(10)),
        eval(
            "queueMicrotask(() => { throw new Error('microtask aborted host'); }); return await host(null);",
            &short_opts(500),
            Some(host),
        ),
    )
    .await
    .expect("fail-safe: eval must return before the test-level timeout")
    .expect_err("throwing microtask should abort pending eval");
    match err {
        JsError::Runtime(msg) => {
            assert!(
                msg.contains("microtask aborted host"),
                "expected JS error message, got: {msg}"
            );
        }
        other => panic!("expected Runtime, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hot_loop_is_killed_at_exec_timeout_even_while_interactive_wait_is_held() {
    let budget = intent_js::InteractiveWaitBudget::new(Duration::from_secs(60));
    let _active_guard = budget.enter();
    let opts = EvalOptions {
        timeout: Duration::from_millis(120),
        memory_limit_bytes: None,
        interactive_wait: Some(budget.clone()),
    };
    let err = tokio::time::timeout(
        intentd_test_support::test_timeout(Duration::from_secs(5)),
        eval("while (true) {}", &opts, None),
    )
    .await
    .expect("hot loop must be killed at exec timeout even while interactive wait guard is held")
    .expect_err("hot loop should time out");
    assert!(matches!(err, JsError::Timeout { ms: 120 }), "got {err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn suspended_interactive_wait_survives_past_exec_timeout() {
    let budget = intent_js::InteractiveWaitBudget::new(Duration::from_secs(60));
    let host: HostFn = Arc::new(|_| {
        Box::pin(async {
            let _guard = intent_js::enter_interactive_wait();
            // timing-guard: intentionally exceed the 80ms eval budget + 250ms outer safety margin while holding an interactive wait guard
            tokio::time::sleep(Duration::from_millis(450)).await;
            Ok(serde_json::json!("completed-after-wait"))
        })
    });
    let opts = EvalOptions {
        timeout: Duration::from_millis(80),
        memory_limit_bytes: None,
        interactive_wait: Some(budget.clone()),
    };
    let out = intent_js::scope_interactive_wait(
        budget,
        eval("return await host(null);", &opts, Some(host)),
    )
    .await
    .expect("suspended interactive wait should survive past exec timeout");
    assert_eq!(out, serde_json::json!("completed-after-wait"));
}
