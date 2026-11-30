// use super::hana_civil_date_time::HanaCivilDateTimeVisitor;
use crate::ToHana;
use jiff::ZonedDateTime;
use std::str::FromStr;

/// Wraps a `jiff::ZonedDateTime`, helps with serializing from and deserializing
/// into `jiff::ZonedDateTime`.
///
/// Note that this is completely based on
/// [`jiff::HanaCivilDateTime`](crate::jiff::HanaCivilDateTime),
/// since HANA's own date formats have no understanding of timezones.
/// All deserialized instances of `ZonedDateTime` have offset `UTC`.
/// All serialized instances of `ZonedDateTime` _must_ have offset `UTC`.
///
/// # Example for serialization
/// ```rust, no_run
/// # let stmt = "...";
/// use hdbconnect::ToHana;
/// use time::{macros::datetime, ZonedDateTime};
/// # let connection = hdbconnect::Connection::new("...").unwrap();
/// let zdt = ZonedDateTime::new() =
///     date(2012, 2, 2).at(2, 2, 2, 200_000_000).in_tz("America/New_York")?;
/// let response = connection.prepare_and_execute(stmt, &(ts.to_hana())).unwrap();
/// ```
///
/// # Example for deserialization
///
/// Deserialize into `HanaOffsetDateTime`,
/// then use `deref` or `to_inner()` to access the contained `jiff::ZonedDateTime`.
///
/// ```rust, no_run
/// use hdbconnect::jiff::HanaZonedDateTime;
/// # let the_query = "...";
/// # let mut connection = hdbconnect::Connection::new("...").unwrap();
/// let dates: Vec<HanaZonedDateTime> = connection.query(the_query).unwrap().try_into().unwrap();
/// let year = (*dates[0]).year();
/// ```
#[derive(Debug)]
pub struct HanaZonedDateTime(ZonedDateTime);
impl HanaZonedDateTime {
    /// Consumes the `HanaZonedDateTime`, returning the wrapped `jiff::ZonedDateTime`.
    #[must_use]
    pub fn into_inner(self) -> ZonedDateTime {
        self.0
    }
}
impl std::ops::Deref for HanaZonedDateTime {
    type Target = ZonedDateTime;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

// ***********
// deserialize
// ***********
impl<'de> serde::de::Deserialize<'de> for HanaZonedDateTime {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        deserializer.deserialize_str(HanaZonedDateTimeVisitor)
    }
}
const DATETIME_FORMAT: &str = "%Y-%m-%dT%H:%M:%S";
const DATETIME_Z_FORMAT: &str = "%Y-%m-%dT%H:%M:%S%z";
const DATETIMESUB_FORMAT: &str = "%Y-%m-%dT%H:%M:%S.%f";
const DATETIMESUB_Z_FORMAT: &str = "%Y-%m-%dT%H:%M:%S.%f%z";

impl FromStr for HanaZonedDateTime {
    type Err = jiff::Error;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        // subsecond is optional
        ZonedDateTime::strptime(DATETIME_FORMAT, input)
            .or_else(|_| ZonedDateTime::strptime(DATETIMESUB_FORMAT, input))
            .or_else(|_| ZonedDateTime::strptime(DATETIME_Z_FORMAT, input))
            .or_else(|_| ZonedDateTime::strptime(DATETIMESUB_Z_FORMAT, input))
            .map(HanaZonedDateTime)
    }
}

struct HanaZonedDateTimeVisitor;
impl serde::de::Visitor<'_> for HanaZonedDateTimeVisitor {
    type Value = HanaZonedDateTime;

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            formatter,
            "a String in the form [year]-[month]-[day]T[hour]:[minute]:[second].[subsecond]"
        )
    }

    fn visit_str<E>(self, value: &str) -> Result<HanaZonedDateTime, E>
    where
        E: serde::de::Error,
    {
        HanaZonedDateTime::from_str(value).map_err(E::custom)
    }
}

/// Helper method for deserializing database values
/// into values of type `time::ZonedDateTime`.
///
/// Since HANA's types [`LongDate`](crate::types::LongDate) and
/// [`SecondDate`](crate::types::SecondDate) have no understanding of time zones,
/// they deserialize only into `ZonedDateTime` values with zero offset
/// (offset =
/// [`time::UtcOffset::UTC`](https://docs.rs/time/latest/time/struct.UtcOffset.html#associatedconstant.UTC)).
///
/// # Example
///
/// Use serde's annotation `serde(deserialize_with = "..")` to refer to this method:
///
/// ```rust
///     #[derive(serde::Deserialize)]
///     struct WithTs {
///         #[serde(deserialize_with = "hdbconnect::jiff::to_zoned_date_time")]
///         ts_o: time::ZonedDateTime,
///     }
/// ```
///
/// Unfortunately, the serde-annotation `deserialize_with` does not cover all cases,
/// since it can only be applied to struct fields;
/// it cannot be applied if you want to deserialize into a `Vec<ZonedDateTime>`
/// or a plain `ZonedDateTime`.
/// The best you can do then is deserialize instead into [`HanaOffsetDateTime`] and use
/// `deref()` or `into_inner()` to access the contained `time::ZonedDateTime`.
#[allow(clippy::missing_errors_doc)]
pub fn to_zoned_date_time<'de, D>(input: D) -> Result<ZonedDateTime, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    input
        .deserialize_str(HanaZonedDateTimeVisitor)
        .map(HanaZonedDateTime::into_inner)
}

//
// serialize
//

impl ToHana<HanaZonedDateTime> for ZonedDateTime {
    fn to_hana(self) -> HanaZonedDateTime {
        HanaZonedDateTime(self)
    }
}

impl serde::ser::Serialize for HanaZonedDateTime {
    fn serialize<S: serde::ser::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.strftime("%Y-%m-%dT%H:%M:%S.%9f").to_string())
    }
}
