//! WAV → 16 kHz mono `f32` samples, the only input whisper.cpp accepts.
//!
//! Accepts RIFF/WAVE with integer PCM (8/16/24/32-bit), IEEE float
//! (32/64-bit), or `WAVE_FORMAT_EXTENSIBLE` wrapping either. Channels are
//! averaged; other sample rates are low-passed and linearly resampled. Any
//! other container (webm, ogg, m4a) is [`Error::InvalidAudio`]: clients
//! convert before sending.

use crate::error::{Error, Result};

/// Whisper's sample rate.
pub const SAMPLE_RATE: u32 = 16_000;

/// Plausible WAV sample rates. The header's rate sizes the resampled
/// output, so anything outside this range is refused before allocating.
const MIN_SAMPLE_RATE: u32 = 4_000;
const MAX_SAMPLE_RATE: u32 = 384_000;

/// Longest clip accepted (30 minutes), bounding the decoded buffer.
pub const MAX_SECONDS: u64 = 30 * 60;

const FORMAT_PCM: u16 = 1;
const FORMAT_FLOAT: u16 = 3;
const FORMAT_EXTENSIBLE: u16 = 0xFFFE;

/// Whether `bytes` starts with a RIFF/WAVE header.
#[must_use]
pub fn is_wav(bytes: &[u8]) -> bool {
    bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WAVE"
}

#[derive(Debug, Clone, Copy)]
struct Format {
    tag: u16,
    channels: u16,
    sample_rate: u32,
    bits: u16,
}

/// Decode a WAV file to 16 kHz mono samples in `[-1, 1]`.
///
/// # Errors
///
/// [`Error::InvalidAudio`] when the bytes are not a supported WAV file.
pub fn decode_wav(bytes: &[u8]) -> Result<Vec<f32>> {
    if !is_wav(bytes) {
        return Err(invalid("local Whisper needs WAV audio (audio/wav)"));
    }
    let mut format: Option<Format> = None;
    let mut data: Option<&[u8]> = None;
    let mut pos = 12usize;
    while pos + 8 <= bytes.len() {
        let id = &bytes[pos..pos + 4];
        let declared = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap_or([0; 4]));
        let body_start = pos + 8;
        let available = bytes.len() - body_start;
        // Streaming writers leave the size at 0 or u32::MAX: take the rest.
        let len = match usize::try_from(declared) {
            Ok(n) if n <= available && !(id == b"data" && n == 0) => n,
            _ => available,
        };
        let body = &bytes[body_start..body_start + len];
        match id {
            b"fmt " => format = Some(parse_format(body)?),
            b"data" => {
                data = Some(body);
                break;
            }
            _ => {}
        }
        pos = body_start + len + (len & 1);
    }
    let format = format.ok_or_else(|| invalid("WAV audio has no fmt chunk"))?;
    let data = data.ok_or_else(|| invalid("WAV audio has no data chunk"))?;
    if format.channels == 0 {
        return Err(invalid("WAV audio declares zero channels"));
    }
    if !(MIN_SAMPLE_RATE..=MAX_SAMPLE_RATE).contains(&format.sample_rate) {
        return Err(invalid(&format!(
            "WAV sample rate {} Hz is outside {MIN_SAMPLE_RATE}-{MAX_SAMPLE_RATE} Hz",
            format.sample_rate
        )));
    }
    let frame_bytes = usize::from(format.channels) * usize::from((format.bits / 8).max(1));
    let frames = u64::try_from(data.len() / frame_bytes).unwrap_or(u64::MAX);
    if frames > MAX_SECONDS * u64::from(format.sample_rate) {
        return Err(invalid(&format!(
            "audio is longer than {} minutes",
            MAX_SECONDS / 60
        )));
    }
    let interleaved = samples(format, data)?;
    let mono = downmix(&interleaved, usize::from(format.channels));
    Ok(resample(&mono, format.sample_rate, SAMPLE_RATE))
}

fn parse_format(body: &[u8]) -> Result<Format> {
    if body.len() < 16 {
        return Err(invalid("WAV fmt chunk is truncated"));
    }
    let u16_at = |i: usize| u16::from_le_bytes([body[i], body[i + 1]]);
    let mut tag = u16_at(0);
    if tag == FORMAT_EXTENSIBLE {
        // cbSize(2) validBits(2) channelMask(4) then the SubFormat GUID,
        // whose first two bytes are the real format tag.
        if body.len() < 26 {
            return Err(invalid("WAV extensible fmt chunk is truncated"));
        }
        tag = u16_at(24);
    }
    Ok(Format {
        tag,
        channels: u16_at(2),
        sample_rate: u32::from_le_bytes([body[4], body[5], body[6], body[7]]),
        bits: u16_at(14),
    })
}

fn samples(format: Format, data: &[u8]) -> Result<Vec<f32>> {
    let out: Vec<f32> = match (format.tag, format.bits) {
        (FORMAT_PCM, 8) => data
            .iter()
            .map(|&b| (f32::from(b) - 128.0) / 128.0)
            .collect(),
        (FORMAT_PCM, 16) => data
            .chunks_exact(2)
            .map(|c| f32::from(i16::from_le_bytes([c[0], c[1]])) / 32_768.0)
            .collect(),
        (FORMAT_PCM, 24) => data
            .chunks_exact(3)
            .map(|c| {
                let v = i32::from_le_bytes([0, c[0], c[1], c[2]]) >> 8;
                #[expect(clippy::cast_precision_loss)]
                let v = v as f32;
                v / 8_388_608.0
            })
            .collect(),
        (FORMAT_PCM, 32) => data
            .chunks_exact(4)
            .map(|c| {
                #[expect(clippy::cast_precision_loss)]
                let v = i32::from_le_bytes([c[0], c[1], c[2], c[3]]) as f32;
                v / 2_147_483_648.0
            })
            .collect(),
        (FORMAT_FLOAT, 32) => data
            .chunks_exact(4)
            .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect(),
        (FORMAT_FLOAT, 64) => data
            .chunks_exact(8)
            .map(|c| {
                #[expect(clippy::cast_possible_truncation)]
                let v = f64::from_le_bytes(c.try_into().unwrap_or([0; 8])) as f32;
                v
            })
            .collect(),
        (tag, bits) => {
            return Err(invalid(&format!(
                "unsupported WAV encoding (format {tag}, {bits}-bit); use PCM or float"
            )))
        }
    };
    Ok(out)
}

fn downmix(interleaved: &[f32], channels: usize) -> Vec<f32> {
    if channels == 1 {
        return interleaved.to_vec();
    }
    #[expect(clippy::cast_precision_loss)]
    let scale = 1.0 / channels as f32;
    interleaved
        .chunks_exact(channels)
        .map(|frame| frame.iter().sum::<f32>() * scale)
        .collect()
}

/// Resample `input` from `from` Hz to `to` Hz. Downsampling first applies a
/// moving-average low-pass sized to the ratio so speech-band content does
/// not alias; then linear interpolation picks the output points.
#[must_use]
pub fn resample(input: &[f32], from: u32, to: u32) -> Vec<f32> {
    if from == to || input.is_empty() {
        return input.to_vec();
    }
    let ratio = f64::from(from) / f64::from(to);
    let filtered;
    let source: &[f32] = if ratio > 1.0 {
        #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let width = ratio.ceil() as usize;
        filtered = box_filter(input, width);
        &filtered
    } else {
        input
    };
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    let out_len = ((input.len() as f64) / ratio).floor() as usize;
    let last = source.len() - 1;
    (0..out_len)
        .map(|i| {
            #[expect(clippy::cast_precision_loss)]
            let at = i as f64 * ratio;
            #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let lo = (at.floor() as usize).min(last);
            let hi = (lo + 1).min(last);
            #[expect(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
            let frac = (at - lo as f64) as f32;
            source[lo] + (source[hi] - source[lo]) * frac
        })
        .collect()
}

fn box_filter(input: &[f32], width: usize) -> Vec<f32> {
    if width <= 1 {
        return input.to_vec();
    }
    let half = width / 2;
    let mut prefix = Vec::with_capacity(input.len() + 1);
    prefix.push(0.0f64);
    for &s in input {
        let next = prefix[prefix.len() - 1] + f64::from(s);
        prefix.push(next);
    }
    (0..input.len())
        .map(|i| {
            let lo = i.saturating_sub(half);
            let hi = (i + width - half).min(input.len());
            #[expect(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
            let avg = ((prefix[hi] - prefix[lo]) / (hi - lo) as f64) as f32;
            avg
        })
        .collect()
}

fn invalid(message: &str) -> Error {
    Error::InvalidAudio(message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wav(tag: u16, channels: u16, rate: u32, bits: u16, data: &[u8]) -> Vec<u8> {
        let mut fmt = Vec::new();
        fmt.extend_from_slice(&tag.to_le_bytes());
        fmt.extend_from_slice(&channels.to_le_bytes());
        fmt.extend_from_slice(&rate.to_le_bytes());
        let block = channels * bits / 8;
        fmt.extend_from_slice(&(rate * u32::from(block)).to_le_bytes());
        fmt.extend_from_slice(&block.to_le_bytes());
        fmt.extend_from_slice(&bits.to_le_bytes());
        let mut out = Vec::new();
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(b"WAVE");
        // An unrelated odd-sized chunk first: exercises padding skip.
        out.extend_from_slice(b"LIST");
        out.extend_from_slice(&3u32.to_le_bytes());
        out.extend_from_slice(&[1, 2, 3, 0]);
        out.extend_from_slice(b"fmt ");
        out.extend_from_slice(&u32::try_from(fmt.len()).unwrap().to_le_bytes());
        out.extend_from_slice(&fmt);
        out.extend_from_slice(b"data");
        out.extend_from_slice(&u32::try_from(data.len()).unwrap().to_le_bytes());
        out.extend_from_slice(data);
        out
    }

    fn pcm16(values: &[i16]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_le_bytes()).collect()
    }

    #[test]
    fn decodes_16k_mono_pcm16_unchanged() {
        let bytes = wav(
            FORMAT_PCM,
            1,
            16_000,
            16,
            &pcm16(&[0, 16_384, -16_384, 32_767]),
        );
        let out = decode_wav(&bytes).unwrap();
        assert_eq!(out.len(), 4);
        assert!((out[1] - 0.5).abs() < 1e-4);
        assert!((out[2] + 0.5).abs() < 1e-4);
    }

    #[test]
    fn averages_stereo_channels() {
        let bytes = wav(
            FORMAT_PCM,
            2,
            16_000,
            16,
            &pcm16(&[16_384, 0, -16_384, -16_384]),
        );
        let out = decode_wav(&bytes).unwrap();
        assert_eq!(out.len(), 2);
        assert!((out[0] - 0.25).abs() < 1e-4);
        assert!((out[1] + 0.5).abs() < 1e-4);
    }

    #[test]
    fn downsamples_48k_to_16k() {
        let data: Vec<u8> = (0..4_800u32).flat_map(|_| 0.25f32.to_le_bytes()).collect();
        let bytes = wav(FORMAT_FLOAT, 1, 48_000, 32, &data);
        let out = decode_wav(&bytes).unwrap();
        assert_eq!(out.len(), 1_600);
        assert!(out.iter().all(|s| (s - 0.25).abs() < 1e-4));
    }

    #[test]
    fn upsamples_8k_to_16k() {
        let out = resample(&[0.0, 1.0, 0.0, -1.0], 8_000, 16_000);
        assert_eq!(out.len(), 8);
        assert!((out[1] - 0.5).abs() < 1e-6);
    }

    #[test]
    fn decodes_24bit_and_extensible() {
        let mut fmt_ext = wav(FORMAT_EXTENSIBLE, 1, 16_000, 24, &[0x00, 0x00, 0x40]);
        // Grow fmt to the 40-byte extensible layout with a PCM SubFormat.
        let fmt_pos = fmt_ext.windows(4).position(|w| w == b"fmt ").unwrap();
        let mut ext = vec![22, 0, 24, 0, 4, 0, 0, 0];
        ext.extend_from_slice(&FORMAT_PCM.to_le_bytes());
        ext.extend_from_slice(&[0; 14]);
        let insert_at = fmt_pos + 8 + 16;
        fmt_ext.splice(insert_at..insert_at, ext);
        fmt_ext[fmt_pos + 4..fmt_pos + 8].copy_from_slice(&40u32.to_le_bytes());
        let out = decode_wav(&fmt_ext).unwrap();
        assert_eq!(out.len(), 1);
        assert!((out[0] - 0.5).abs() < 1e-4);
    }

    #[test]
    fn streaming_data_size_takes_the_rest() {
        let mut bytes = wav(FORMAT_PCM, 1, 16_000, 16, &pcm16(&[1, 2, 3]));
        let n = bytes.len();
        bytes[n - 10..n - 6].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(decode_wav(&bytes).unwrap().len(), 3);
    }

    /// A header's sample rate sizes the resampled output: an absurd rate
    /// must be refused before it can ask for terabytes (review of
    /// intentd#4046).
    #[test]
    fn rejects_implausible_sample_rates() {
        for rate in [1, 100, 3_999, 384_001, u32::MAX] {
            let bytes = wav(FORMAT_PCM, 1, rate, 8, &[128; 64]);
            let err = decode_wav(&bytes).unwrap_err();
            assert!(err.to_string().contains("sample rate"), "{rate}: {err}");
        }
        assert!(decode_wav(&wav(FORMAT_PCM, 1, 4_000, 8, &[128; 64])).is_ok());
        assert!(decode_wav(&wav(FORMAT_PCM, 1, 384_000, 8, &[128; 64])).is_ok());
    }

    #[test]
    fn rejects_audio_longer_than_the_cap() {
        // 8-bit mono at 4 kHz: MAX_SECONDS + 1 seconds of samples.
        let samples = vec![128u8; (usize::try_from(MAX_SECONDS).unwrap() + 1) * 4_000];
        let err = decode_wav(&wav(FORMAT_PCM, 1, 4_000, 8, &samples)).unwrap_err();
        assert!(err.to_string().contains("longer than"), "{err}");
    }

    #[test]
    fn rejects_non_wav_and_unsupported_encodings() {
        let webm = [0x1A, 0x45, 0xDF, 0xA3, 0, 0, 0, 0, 0, 0, 0, 0];
        assert!(matches!(decode_wav(&webm), Err(Error::InvalidAudio(_))));
        let alaw = wav(6, 1, 8_000, 8, &[0; 4]);
        let err = decode_wav(&alaw).unwrap_err();
        assert!(
            err.to_string().contains("unsupported WAV encoding"),
            "{err}"
        );
        let mut no_data = wav(FORMAT_PCM, 1, 16_000, 16, &[]);
        let pos = no_data.windows(4).position(|w| w == b"data").unwrap();
        no_data.truncate(pos);
        assert!(decode_wav(&no_data)
            .unwrap_err()
            .to_string()
            .contains("no data chunk"));
    }
}
