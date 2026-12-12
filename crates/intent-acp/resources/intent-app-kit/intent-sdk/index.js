// Vendored from @intent-hq/apps (intent-hq/intent-apps). Do not edit: run `npm run sync-template`.
export * from "./types.js";
export * from "./errors.js";
export { connect, hasBridge, resetConnection, wrapBridge, } from "./client.js";
export { createMockBridge, MOCK_PROVIDERS, MOCK_WORKSPACES, } from "./mock.js";
export { isBlockedAddress, } from "./mock-privileged.js";
export { commandProblem, effectiveBinding, fsEntryProblem, normalizeScopes, originMatches, originProblem, PROGRAM_NAME_RE, SECRET_NAME_RE, } from "./scopes.js";
export { computeRisk, defaultExecutionPolicy, isBroadWritePath, isSensitivePath, riskFlags, SENSITIVE_HOME_PATHS, SENSITIVE_HOME_PATHS_MAC, } from "./risk.js";
export { base64ToBytes, base64ToText, bytesToBase64, textToBase64 } from "./base64.js";
export { validateManifest, APP_ID_RE, SEMVER_RE, WINDOW_DEFAULTS, } from "./manifest.js";
export { bundleHash, BundleHasher, fileHeader, BUNDLE_HASH_RE, HASH_PREFIX } from "./hash.js";
export { bundlePathProblem, compareBytes, compareUtf8 } from "./paths.js";
export { Sha256, sha256Hex } from "./sha256.js";
export { isRootSignaturePath } from "./hash.js";
export { httpsUrlProblem, KEY_ID_RE } from "./manifest.js";
export { parseSignatureFile, signatureMessage, unverifiedAppSignature, SIGNATURE_ALGORITHM_RE, SIGNATURE_MESSAGE_PREFIX, SIGNATURE_VALUE_RE, } from "./signature.js";
