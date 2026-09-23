//! Types every part of the API shares.

use std::time::SystemTime;

use serde::{Deserialize, Serialize};

/// A JSON object as the engine sends it (inputs, outputs, metadata,
/// payloads, fields this crate does not model).
pub type JsonObject = serde_json::Map<String, serde_json::Value>;

/// A string enum of the spec whose value set may grow: every known value
/// is a variant, and anything else is kept in `Other` rather than failing
/// to parse.
macro_rules! string_enum {
    (
        $(#[$meta:meta])*
        $name:ident {
            $( $(#[$variant_meta:meta])* $variant:ident => $wire:literal, )+
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum $name {
            $( $(#[$variant_meta])* $variant, )+
            /// A value this version of the crate does not know, exactly as
            /// the engine spelled it.
            Other(String),
        }

        impl $name {
            /// The value as the engine spells it.
            #[must_use]
            pub fn as_str(&self) -> &str {
                match self {
                    $( Self::$variant => $wire, )+
                    Self::Other(other) => other,
                }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = <String as serde::Deserialize>::deserialize(deserializer)?;
                Ok(match text.as_str() {
                    $( $wire => Self::$variant, )+
                    _ => Self::Other(text),
                })
            }
        }
    };
}
pub(crate) use string_enum;

string_enum! {
    /// Sort direction of the log, cron and scheduled-run lists.
    SortDirection {
        /// Ascending.
        Asc => "ASC",
        /// Descending.
        Desc => "DESC",
    }
}

/// `value` as a JSON object, or why it is not one. Shared by the filter
/// payload, the webhook static payload and the CEL input.
pub(crate) fn to_object(
    value: &impl Serialize,
    what: &str,
) -> std::result::Result<JsonObject, String> {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::Object(object)) => Ok(object),
        Ok(other) => Err(format!("{what} must be a JSON object, not {other}")),
        Err(error) => Err(format!("{what} could not be serialized: {error}")),
    }
}

/// The `metadata` every resource carries.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ResourceMeta {
    /// The resource's id.
    pub id: String,
    /// When it was created.
    #[serde(deserialize_with = "crate::time::deserialize")]
    pub created_at: SystemTime,
    /// When it last changed.
    #[serde(deserialize_with = "crate::time::deserialize")]
    pub updated_at: SystemTime,
}

/// One page of a list.
#[derive(Clone, Debug, Deserialize)]
#[non_exhaustive]
pub struct Page<T> {
    /// The items on this page.
    #[serde(default = "Vec::new")]
    pub rows: Vec<T>,
    /// Where this page sits. Some lists never say (the webhook list on
    /// every engine, the worker list on v0.80.0), so this is `None` there.
    #[serde(default)]
    pub pagination: Option<Pagination>,
}

impl<T> Page<T> {
    /// Whether the engine reports a page after this one. `false` when the
    /// list does not report pagination at all.
    #[must_use]
    pub fn has_next(&self) -> bool {
        self.pagination.is_some_and(Pagination::has_next)
    }
}

/// The engine's `PaginationResponse`. Pages count from 1; `next_page` keeps
/// counting past the last page, so compare `current_page` with `num_pages`
/// (as [`has_next`](Pagination::has_next) does) rather than trusting it.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[non_exhaustive]
pub struct Pagination {
    /// The page this is, counting from 1.
    #[serde(default)]
    pub current_page: Option<i64>,
    /// The page after it, as the engine counts.
    #[serde(default)]
    pub next_page: Option<i64>,
    /// How many pages there are.
    #[serde(default)]
    pub num_pages: Option<i64>,
}

impl Pagination {
    /// Whether there is a page after the current one.
    #[must_use]
    pub fn has_next(self) -> bool {
        matches!((self.current_page, self.num_pages), (Some(current), Some(pages)) if current < pages)
    }
}

/// Reads an explicit `null` as the type's default. The engine writes `null`
/// for list fields it has nothing for (`worker:update` answers with
/// `"actions": null`), and `#[serde(default)]` alone only covers a key that
/// is absent.
pub(crate) fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + serde::Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    string_enum! {
        /// A test enum.
        Colour {
            /// Red.
            Red => "RED",
        }
    }

    #[test]
    fn a_string_enum_round_trips_known_and_unknown_values() {
        assert_eq!(
            serde_json::from_str::<Colour>(r#""RED""#).unwrap(),
            Colour::Red
        );
        let other: Colour = serde_json::from_str(r#""MAUVE""#).unwrap();
        assert_eq!(other, Colour::Other("MAUVE".into()));
        assert_eq!(serde_json::to_string(&other).unwrap(), r#""MAUVE""#);
        assert_eq!(Colour::Red.to_string(), "RED");
    }

    #[test]
    fn a_page_tolerates_missing_rows_and_pagination() {
        let page: Page<u8> = serde_json::from_str("{}").unwrap();
        assert!(page.rows.is_empty());
        assert!(page.pagination.is_none());
        assert!(!page.has_next());
        let page: Page<u8> = serde_json::from_str(
            r#"{"rows":[1,2],"pagination":{"current_page":1,"next_page":2,"num_pages":3}}"#,
        )
        .unwrap();
        assert_eq!(page.rows, [1, 2]);
        assert!(page.has_next());
    }

    #[test]
    fn the_last_page_has_no_next_even_though_next_page_counts_on() {
        // Observed on both engines (Task 0 (e)): offset past the last page.
        let page: Page<u8> = serde_json::from_str(
            r#"{"rows":[],"pagination":{"current_page":2,"next_page":3,"num_pages":2}}"#,
        )
        .unwrap();
        assert!(!page.has_next());
        // The log list reports all zeros.
        let page: Page<u8> = serde_json::from_str(
            r#"{"rows":[],"pagination":{"current_page":0,"next_page":0,"num_pages":0}}"#,
        )
        .unwrap();
        assert!(!page.has_next());
    }
}
