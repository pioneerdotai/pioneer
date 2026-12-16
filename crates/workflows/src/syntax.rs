use anyhow::Result;
use serde::Deserialize;
use serde_json::Value;
// Preserve duplicate-key diagnostics for raw artifact bytes and string mapConfig.
pub fn parse_json(bytes: &[u8]) -> Result<Value> {
    use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
    struct Unique(Value);
    struct Check;
    impl<'de> Deserialize<'de> for Unique {
        fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
            d.deserialize_any(Check)
        }
    }
    impl<'de> Visitor<'de> for Check {
        type Value = Unique;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("JSON")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> std::result::Result<Unique, A::Error> {
            let mut out = serde_json::Map::new();
            while let Some(k) = a.next_key::<String>()? {
                if out.contains_key(&k) {
                    return Err(de::Error::custom("duplicate key"));
                }
                out.insert(k, a.next_value::<Unique>()?.0);
            }
            Ok(Unique(Value::Object(out)))
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> std::result::Result<Unique, A::Error> {
            let mut out = vec![];
            while let Some(v) = a.next_element::<Unique>()? {
                out.push(v.0)
            }
            Ok(Unique(Value::Array(out)))
        }
        fn visit_unit<E>(self) -> std::result::Result<Unique, E> {
            Ok(Unique(Value::Null))
        }
        fn visit_str<E>(self, v: &str) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
        fn visit_bool<E>(self, v: bool) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
        fn visit_i64<E>(self, v: i64) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
        fn visit_u64<E>(self, v: u64) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
        fn visit_f64<E>(self, v: f64) -> std::result::Result<Unique, E> {
            Ok(Unique(v.into()))
        }
    }
    Ok(serde_json::from_slice::<Unique>(bytes)?.0)
}
