use serde::{Deserialize, Deserializer, Serialize};
use std::{fmt, str::FromStr};

pub const MAX_ID_BYTES: usize = 128;

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum IdError {
    #[error("{kind} must not be empty")]
    Empty { kind: &'static str },
    #[error("{kind} must not exceed {MAX_ID_BYTES} bytes")]
    TooLong { kind: &'static str },
    #[error("{kind} can contain only ASCII letters, digits, \"_\", and \"-\"")]
    InvalidCharacter { kind: &'static str },
}

fn validate(kind: &'static str, value: &str) -> Result<(), IdError> {
    if value.is_empty() {
        return Err(IdError::Empty { kind });
    }
    if value.len() > MAX_ID_BYTES {
        return Err(IdError::TooLong { kind });
    }
    if !value
        .chars()
        .all(|character| nanoid::alphabet::SAFE.contains(&character))
    {
        return Err(IdError::InvalidCharacter { kind });
    }
    Ok(())
}

macro_rules! id_type {
    ($name:ident, $kind:literal) => {
        #[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(formatter)
            }
        }

        impl FromStr for $name {
            type Err = IdError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                validate($kind, value)?;
                Ok(Self(value.to_owned()))
            }
        }

        impl TryFrom<&str> for $name {
            type Error = IdError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                value.parse()
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                validate($kind, &value)?;
                Ok(Self(value))
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                Self::try_from(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
            }
        }
    };
}

id_type!(RunId, "run ID");
id_type!(ExecutionId, "execution ID");
id_type!(TaskId, "task ID");
id_type!(WorkflowId, "workflow ID");
id_type!(WorkflowVersion, "workflow version");

impl RunId {
    pub fn generate() -> Self {
        Self(nanoid::nanoid!())
    }
}

impl WorkflowVersion {
    pub const LEN: usize = 16;

    /// The first [`Self::LEN`] hex characters of the SHA-256 of `canonical`.
    pub(crate) fn fingerprint(canonical: &[u8]) -> Self {
        use sha2::{Digest, Sha256};
        let hex: String = Sha256::digest(canonical)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        Self(hex[..Self::LEN].to_owned())
    }
}

impl ExecutionId {
    pub fn for_step(step: u32) -> Self {
        Self(step.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_accept_the_portable_subject_segment_format() {
        assert!(RunId::try_from("run-1_ok").is_ok());
        assert!(RunId::try_from("-run").is_ok());
        assert!(RunId::try_from("_run").is_ok());
        assert!(ExecutionId::try_from("0").is_ok());
        assert!(TaskId::try_from("send-email").is_ok());
        assert!(WorkflowId::try_from("onboarding").is_ok());
    }

    #[test]
    fn ids_reject_invalid_or_long_values() {
        assert!(RunId::try_from("").is_err());
        assert!(RunId::try_from("run.1").is_err());
        assert!(RunId::try_from("r".repeat(MAX_ID_BYTES + 1)).is_err());
        assert!(ExecutionId::try_from("step:1").is_err());
    }

    #[test]
    fn generated_run_ids_are_valid_nano_ids() {
        let run_id = RunId::generate();
        assert_eq!(run_id.as_str().len(), 21);
        assert!(RunId::try_from(run_id.as_str()).is_ok());
    }

    #[test]
    fn deserialization_validates_ids() {
        assert!(serde_json::from_str::<RunId>("\"run-1\"").is_ok());
        assert!(serde_json::from_str::<RunId>("\"run.1\"").is_err());
    }
}
