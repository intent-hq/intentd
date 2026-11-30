// Vendored from @intent-hq/apps (intent-hq/intent-apps). Do not edit: run `npm run sync-template`.
/** Base64 helpers for the M3 byte fields (`bodyBase64`, `contentBase64`). Standard alphabet, with padding. */
const encoder = new TextEncoder();
export function bytesToBase64(bytes) {
    let bin = "";
    const CHUNK = 0x8000;
    for (let i = 0; i < bytes.length; i += CHUNK) {
        bin += String.fromCharCode(...bytes.subarray(i, i + CHUNK));
    }
    return btoa(bin);
}
/** Decode standard base64. Throws on a bad character or length. */
export function base64ToBytes(b64) {
    if (!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(b64)) {
        throw new TypeError("not valid base64");
    }
    const bin = atob(b64);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++)
        out[i] = bin.charCodeAt(i);
    return out;
}
export function textToBase64(text) {
    return bytesToBase64(encoder.encode(text));
}
/** Decode base64, then UTF-8 (bad sequences become U+FFFD). */
export function base64ToText(b64) {
    return new TextDecoder("utf-8").decode(base64ToBytes(b64));
}
