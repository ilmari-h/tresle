use serde::{Deserialize, Deserializer, Serialize};
use std::{fmt, str::FromStr};

pub const MAX_ID_BYTES: usize = 128;
pub const MAX_PROJECT_ID_BYTES: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum IdError {
    #[error("{kind} must not be empty")]
    Empty { kind: &'static str },
    #[error("{kind} must not exceed {max} bytes")]
    TooLong { kind: &'static str, max: usize },
    #[error("{kind} can contain only {alphabet}")]
    InvalidCharacter {
        kind: &'static str,
        alphabet: &'static str,
    },
    #[error("task \"{task}\": version must be at least 1")]
    ZeroVersion { task: String },
}

struct Rule {
    max: usize,
    alphabet: &'static str,
    allows: fn(char) -> bool,
}

const ID: Rule = Rule {
    max: MAX_ID_BYTES,
    alphabet: "ASCII letters, digits, \"_\", and \"-\"",
    allows: |character| nanoid::alphabet::SAFE.contains(&character),
};

/// No `_`, because `_` separates the project from the task in a consumer name.
const PROJECT_ID: Rule = Rule {
    max: MAX_PROJECT_ID_BYTES,
    alphabet: "ASCII letters, digits, and \"-\"",
    allows: |character| character.is_ascii_alphanumeric() || character == '-',
};

/// The same check as [`TaskId`] parsing, for a compile-time task ID.
pub(crate) const fn is_valid_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_ID_BYTES {
        return false;
    }
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if !(byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-') {
            return false;
        }
        index += 1;
    }
    true
}

fn validate(rule: &Rule, kind: &'static str, value: &str) -> Result<(), IdError> {
    if value.is_empty() {
        return Err(IdError::Empty { kind });
    }
    if value.len() > rule.max {
        return Err(IdError::TooLong {
            kind,
            max: rule.max,
        });
    }
    if !value.chars().all(rule.allows) {
        return Err(IdError::InvalidCharacter {
            kind,
            alphabet: rule.alphabet,
        });
    }
    Ok(())
}

macro_rules! id_type {
    ($name:ident, $kind:literal) => {
        id_type!($name, $kind, ID);
    };
    ($name:ident, $kind:literal, $rule:ident) => {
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
                validate(&$rule, $kind, value)?;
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
                validate(&$rule, $kind, &value)?;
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

id_type!(ProjectId, "project ID", PROJECT_ID);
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
    #[doc(hidden)]
    pub fn fingerprint(canonical: &[u8]) -> Self {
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
    fn the_const_check_matches_the_task_id_rule() {
        for value in [
            "send-email",
            "a_b",
            "",
            "a.b",
            "a b",
            "é",
            &"t".repeat(MAX_ID_BYTES + 1),
        ] {
            assert_eq!(
                is_valid_id(value),
                TaskId::try_from(value).is_ok(),
                "{value:?}"
            );
        }
    }

    #[test]
    fn ids_reject_invalid_or_long_values() {
        assert!(RunId::try_from("").is_err());
        assert!(RunId::try_from("run.1").is_err());
        assert!(RunId::try_from("r".repeat(MAX_ID_BYTES + 1)).is_err());
        assert!(ExecutionId::try_from("step:1").is_err());
    }

    #[test]
    fn project_ids_reject_the_consumer_name_separator() {
        assert!(ProjectId::try_from("billing-eu1").is_ok());
        assert!(ProjectId::try_from("billing_eu").is_err());
        assert!(ProjectId::try_from("billing.eu").is_err());
        assert!(ProjectId::try_from("").is_err());
        assert!(ProjectId::try_from("p".repeat(MAX_PROJECT_ID_BYTES)).is_ok());
        assert!(ProjectId::try_from("p".repeat(MAX_PROJECT_ID_BYTES + 1)).is_err());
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
