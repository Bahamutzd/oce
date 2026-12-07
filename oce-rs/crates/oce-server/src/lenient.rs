//! 复用的 serde 反序列化辅助：对应 pydantic lax 模式的标量转换。
//!
//! 数字字符串转整数/浮点（`"30"`、`"24.0"`）、布尔字符串（`"true"`、`"off"`）、
//! 无小数部分的浮点转整数；真正非法的输入报错（由 `errors` 映射为 422）。
//! 错误文案沿用 pydantic 原文，`errors::serde_error_to_field` 依赖其前缀归类。

use std::fmt;

use serde::Deserializer;
use serde::de::{self, Visitor};

const INT_MSG: &str = "Input should be a valid integer, unable to parse string as an integer";
const INT_FRAC_MSG: &str = "Input should be a valid integer, got a number with a fractional part";
const FLOAT_MSG: &str = "Input should be a valid number, unable to parse string as a number";
const BOOL_MSG: &str = "Input should be a valid boolean, unable to interpret input";

/// pydantic 布尔词表（大小写不敏感）。
pub fn parse_bool_str(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "t" | "yes" | "y" | "on" => Some(true),
        "0" | "false" | "f" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

/// 字符串 → 整数：整数文本直接解析，浮点文本仅在无小数部分时接受。
pub fn parse_int_str(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if let Ok(v) = s.parse::<i64>() {
        return Some(v);
    }
    float_to_int(s.parse::<f64>().ok()?)
}

fn float_to_int(f: f64) -> Option<i64> {
    // 2^63 以内才可无损落入 i64。
    if f.is_finite() && f.fract() == 0.0 && f.abs() < 2f64.powi(63) {
        Some(f as i64)
    } else {
        None
    }
}

struct IntVisitor;
impl Visitor<'_> for IntVisitor {
    type Value = i64;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(INT_MSG)
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<i64, E> {
        Ok(v)
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<i64, E> {
        i64::try_from(v).map_err(|_| E::custom(INT_MSG))
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<i64, E> {
        float_to_int(v).ok_or_else(|| E::custom(INT_FRAC_MSG))
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<i64, E> {
        parse_int_str(v).ok_or_else(|| E::custom(INT_MSG))
    }
}

struct FloatVisitor;
impl Visitor<'_> for FloatVisitor {
    type Value = f64;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(FLOAT_MSG)
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<f64, E> {
        Ok(v as f64)
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<f64, E> {
        Ok(v as f64)
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<f64, E> {
        Ok(v)
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<f64, E> {
        match v.trim().parse::<f64>() {
            Ok(f) if f.is_finite() => Ok(f),
            _ => Err(E::custom(FLOAT_MSG)),
        }
    }
}

struct BoolVisitor;
impl Visitor<'_> for BoolVisitor {
    type Value = bool;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(BOOL_MSG)
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<bool, E> {
        Ok(v)
    }
    // pydantic lax：整数 0/1 视为布尔。
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<bool, E> {
        match v {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(E::custom(BOOL_MSG)),
        }
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<bool, E> {
        self.visit_i64(i64::try_from(v).unwrap_or(i64::MAX))
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<bool, E> {
        if v == 0.0 || v == 1.0 {
            Ok(v == 1.0)
        } else {
            Err(E::custom(BOOL_MSG))
        }
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<bool, E> {
        parse_bool_str(v).ok_or_else(|| E::custom(BOOL_MSG))
    }
}

pub fn int<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    d.deserialize_any(IntVisitor)
}

pub fn float<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
    d.deserialize_any(FloatVisitor)
}

pub fn boolean<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    d.deserialize_any(BoolVisitor)
}

/// 生成 `Option<T>` 版本：`null` 视为未提供，其余走对应的宽松转换。
macro_rules! optional {
    ($name:ident, $inner:ident, $ty:ty) => {
        pub fn $name<'de, D: Deserializer<'de>>(d: D) -> Result<Option<$ty>, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Option<$ty>;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("a scalar or null")
                }
                fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(None)
                }
                fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
                    Ok(None)
                }
                fn visit_some<D2: Deserializer<'de>>(
                    self,
                    d: D2,
                ) -> Result<Self::Value, D2::Error> {
                    $inner(d).map(Some)
                }
            }
            d.deserialize_option(V)
        }
    };
}
optional!(opt_int, int, i64);
optional!(opt_float, float, f64);

#[cfg(test)]
mod tests {
    use serde::Deserialize;
    use serde_json::json;

    #[derive(Debug, Deserialize)]
    struct T {
        #[serde(deserialize_with = "super::int")]
        a: i64,
        #[serde(default, deserialize_with = "super::opt_int")]
        b: Option<i64>,
        #[serde(default, deserialize_with = "super::opt_float")]
        c: Option<f64>,
        #[serde(default, deserialize_with = "super::boolean")]
        d: bool,
    }

    fn parse(v: serde_json::Value) -> Result<T, serde_json::Error> {
        serde_json::from_value(v)
    }

    #[test]
    fn accepts_lax_scalars() {
        let t = parse(json!({"a": "30", "b": 24.0, "c": "0.5", "d": "Yes"})).unwrap();
        assert_eq!((t.a, t.b, t.c, t.d), (30, Some(24), Some(0.5), true));
        let t = parse(json!({"a": " 7.0 ", "b": null, "c": null, "d": "off"})).unwrap();
        assert_eq!((t.a, t.b, t.c, t.d), (7, None, None, false));
        assert!(!parse(json!({"a": 1, "d": 0})).unwrap().d);
    }

    #[test]
    fn rejects_invalid_scalars() {
        assert!(parse(json!({"a": "abc"})).is_err());
        assert!(parse(json!({"a": 1.5})).is_err());
        assert!(parse(json!({"a": "1.5"})).is_err());
        assert!(parse(json!({"a": [1]})).is_err());
        assert!(parse(json!({"a": 1, "d": "maybe"})).is_err());
        assert!(parse(json!({"a": 1, "d": 2})).is_err());
        assert!(parse(json!({"a": 1, "c": "nan"})).is_err());
    }
}
