//! Curated whisper.cpp ggml models served from the public
//! `ggerganov/whisper.cpp` model repository. Sizes and SHA-256 digests are
//! the repository's LFS metadata; a download that does not match both is
//! discarded.

/// One downloadable model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WhisperModelSpec {
    /// Wire id (`voice.whisper.model` value).
    pub id: &'static str,
    /// File name in the model repository and on disk.
    pub file: &'static str,
    /// Exact file size in bytes.
    pub size_bytes: u64,
    /// Lowercase hex SHA-256 of the file.
    pub sha256: &'static str,
    /// English-only model: ignores the language hint.
    pub english_only: bool,
}

/// The `voice.whisper.model` default.
pub const DEFAULT_MODEL: &str = "base";

/// Model ids in catalog order (the `voice.whisper.model` enum).
pub const MODEL_IDS: &[&str] = &[
    "tiny",
    "base",
    "base.en",
    "small",
    "small.en",
    "large-v3-turbo-q5_0",
];

/// The catalog, smallest first.
pub const MODELS: &[WhisperModelSpec] = &[
    WhisperModelSpec {
        id: "tiny",
        file: "ggml-tiny.bin",
        size_bytes: 77_691_713,
        sha256: "be07e048e1e599ad46341c8d2a135645097a538221678b7acdd1b1919c6e1b21",
        english_only: false,
    },
    WhisperModelSpec {
        id: "base",
        file: "ggml-base.bin",
        size_bytes: 147_951_465,
        sha256: "60ed5bc3dd14eea856493d334349b405782ddcaf0028d4b5df4088345fba2efe",
        english_only: false,
    },
    WhisperModelSpec {
        id: "base.en",
        file: "ggml-base.en.bin",
        size_bytes: 147_964_211,
        sha256: "a03779c86df3323075f5e796cb2ce5029f00ec8869eee3fdfb897afe36c6d002",
        english_only: true,
    },
    WhisperModelSpec {
        id: "small",
        file: "ggml-small.bin",
        size_bytes: 487_601_967,
        sha256: "1be3a9b2063867b937e64e2ec7483364a79917e157fa98c5d94b5c1fffea987b",
        english_only: false,
    },
    WhisperModelSpec {
        id: "small.en",
        file: "ggml-small.en.bin",
        size_bytes: 487_614_201,
        sha256: "c6138d6d58ecc8322097e0f987c32f1be8bb0a18532a3f88f734d1bbf9c41e5d",
        english_only: true,
    },
    WhisperModelSpec {
        id: "large-v3-turbo-q5_0",
        file: "ggml-large-v3-turbo-q5_0.bin",
        size_bytes: 574_041_195,
        sha256: "394221709cd5ad1f40c46e6031ca61bce88931e6e088c188294c6d5a55ffa7e2",
        english_only: false,
    },
];

/// Look up a catalog model by wire id.
#[must_use]
pub fn spec(id: &str) -> Option<&'static WhisperModelSpec> {
    MODELS.iter().find(|m| m.id == id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_match_catalog_and_default_exists() {
        let ids: Vec<&str> = MODELS.iter().map(|m| m.id).collect();
        assert_eq!(ids, MODEL_IDS);
        assert!(spec(DEFAULT_MODEL).is_some());
        assert!(spec("medium").is_none());
        for m in MODELS {
            assert_eq!(m.sha256.len(), 64, "{}", m.id);
            assert_eq!(
                m.english_only,
                m.id.split('.').nth(1) == Some("en"),
                "{}",
                m.id
            );
        }
    }
}
