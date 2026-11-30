use crate::ToHana;
use jiff::civil::DateTime;
use std::str::FromStr;

/// Wraps a `jiff::civil::DateTime`, helps with serializing from and deserializing
/// into `jiff::civil::DateTime`.
///
/// # Example for serialization
/// ```rust, no_run
/// use hdbconnect::{ToHana,jiff::HanaCivilDateTime};
/// use jiff::civil::DateTime;
/// # let stmt = "...";
/// # let mut connection = hdbconnect::Connection::new("...").unwrap();
/// let dt = DateTime::new(2012, 2,2,2,2,2, 200_000_000);
/// let response = connection.prepare_and_execute(stmt, &(dt.to_hana())).unwrap();
/// ```
///
/// # Example for deserialization
///
/// Deserialize into `HanaCivilDateTime`,
/// then use `deref()` or `to_inner()` to access the contained `jiff::civil::DateTime`.
///
/// ```rust, no_run
/// use hdbconnect::time::HanaCivilDateTime;
/// let the_query = "...";
/// # let mut connection = hdbconnect::Connection::new("...").unwrap();
/// # let the_query = "...";
/// let dates: Vec<HanaCivilDateTime> = connection.query(the_query).unwrap().try_into().unwrap();
/// let year = (*dates[0]).year();
/// ```
#[derive(Debug)]
pub struct HanaCivilDateTime(pub DateTime);
impl HanaCivilDateTime {
    /// Consumes the `HanaCivilDateTime`, returning the wrapped `jiff::civil::DateTime`.
    #[must_use]
    pub fn into_inner(self) -> DateTime {
        self.0
    }
}
impl std::ops::Deref for HanaCivilDateTime {
    type Target = DateTime;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

// ***********
// deserialize
// ***********
impl<'de> serde::de::Deserialize<'de> for HanaCivilDateTime {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::de::Deserializer<'de>,
    {
        deserializer.deserialize_str(HanaCivilDateTimeVisitor)
    }
}
const DATETIME_FORMAT: &str = "%Y-%m-%dT%H:%M:%S";
const DATETIMESUB_FORMAT: &str = "%Y-%m-%dT%H:%M:%S.%f";
impl FromStr for HanaCivilDateTime {
    type Err = jiff::Error;
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        // subsecond is optional
        DateTime::strptime(DATETIMESUB_FORMAT, input)
            .or_else(|_| DateTime::strptime(DATETIME_FORMAT, input))
            .map(HanaCivilDateTime)
    }
}

struct HanaCivilDateTimeVisitor;
impl serde::de::Visitor<'_> for HanaCivilDateTimeVisitor {
    type Value = HanaCivilDateTime;

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            formatter,
            "a String in the form [year]-[month]-[day]T[hour]:[minute]:[second].[subsecond]"
        )
    }

    fn visit_str<E>(self, value: &str) -> Result<HanaCivilDateTime, E>
    where
        E: serde::de::Error,
    {
        HanaCivilDateTime::from_str(value).map_err(E::custom)
    }
}

/// Helper method for deserializing database values
/// into values of type `time::PrimitiveDateTime`.
///
/// Since HANA's types [`LongDate`](crate::types::LongDate) and
/// [`SecondDate`](crate::types::SecondDate) have no understanding of time zones,
/// they deserialize naturally into `PrimitiveDateTime` values.
///
/// # Example
///
/// Use serde's annotation `serde(deserialize_with = "..")` to refer to this method:
///
/// ```rust
///     use time::PrimitiveDateTime;
///     #[derive(serde::Deserialize)]
///     struct WithTs {
///         #[serde(deserialize_with = "hdbconnect::jiff::to_civil_date_time")]
///         ts_o: PrimitiveDateTime,
///     }
/// ```
///
/// Unfortunately, the serde-annotation `deserialize_with` does not cover all cases,
/// since it can only be applied to struct fields;
/// it cannot be applied if you want to deserialize into a `Vec<PrimitiveDateTime>`
/// or a plain `PrimitiveDateTime`.
/// The best you can do then is to deserialize instead into [`HanaCivilDateTime`] and use
/// `deref()` or `into_inner()` to access the contained `time::PrimitivetDateTime`.
#[allow(clippy::missing_errors_doc)]
pub fn to_civil_date_time<'de, D>(input: D) -> Result<DateTime, D::Error>
where
    D: serde::de::Deserializer<'de>,
{
    input
        .deserialize_str(HanaCivilDateTimeVisitor)
        .map(HanaCivilDateTime::into_inner)
}

//
// serialize
//

impl ToHana<HanaCivilDateTime> for DateTime {
    fn to_hana(self) -> HanaCivilDateTime {
        HanaCivilDateTime(self)
    }
}

impl serde::ser::Serialize for HanaCivilDateTime {
    fn serialize<S: serde::ser::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.strftime("%Y-%m-%dT%H:%M:%S.%9f").to_string())
    }
}
