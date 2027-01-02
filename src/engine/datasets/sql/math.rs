//! Numeric SQL functions. Parse once, then evaluate without argument vectors.
use super::*;
macro_rules! functions {
    ($($name:ident => $sql:literal),*) => {
        #[derive(Clone, Copy, PartialEq)]
        pub(super) enum Function { $($name),* }
        impl Function {
            pub fn parse(name: &str) -> Option<Self> {
                match name { $($sql => Some(Self::$name),)* "ceiling"=>Some(Self::Ceil),"power"=>Some(Self::Pow), _=>None }
            }
            pub fn name(self) -> &'static str { match self { $(Self::$name => $sql),* } }
        }
    }
}
functions! {
    Abs=>"abs", Acos=>"acos", Asin=>"asin", Atan=>"atan", Atan2=>"atan2",
    Ceil=>"ceil", Cos=>"cos", Exp=>"exp", Floor=>"floor", Ln=>"ln",
    Log=>"log", Log2=>"log2", Log10=>"log10", Pow=>"pow", Round=>"round",
    Sin=>"sin", Sqrt=>"sqrt", Tan=>"tan", Trunc=>"trunc"
}
impl Function {
    pub fn check(self, second: bool) -> Result<()> {
        use Function::*;
        if !matches!(self, Round | Trunc) && second != matches!(self, Atan2 | Pow | Log) {
            return Err(format!(
                "400 {} expects {} arguments",
                self.name(),
                if second { 1 } else { 2 }
            ));
        }
        Ok(())
    }
    pub fn apply(self, v: Value, arg: Option<Value>) -> Result<Value> {
        use Function::*;
        if v.is_null() || arg.as_ref().is_some_and(Value::is_null) {
            return Ok(Value::Null);
        }
        let y = match arg {
            None => 0.,
            Some(a) => a.as_f64().ok_or("400 expected numeric argument")?,
        };
        if matches!(self, Round | Trunc) && (y.fract() != 0. || y.abs() > 15.) {
            return Err("400 decimal places must be an integer from -15 to 15".into());
        }
        if v.is_i64() || v.is_u64() {
            if matches!(self, Floor | Ceil) || matches!(self, Round | Trunc) && y >= 0. {
                return Ok(v);
            }
            if self == Abs {
                return Ok(v.as_i64().map_or(v, |i| Value::from(i.unsigned_abs())));
            }
        }
        let x = v.as_f64().ok_or("400 expected numeric argument")?;
        let n = match self {
            Abs => x.abs(),
            Acos => x.acos(),
            Asin => x.asin(),
            Atan => x.atan(),
            Atan2 => x.atan2(y),
            Ceil => x.ceil(),
            Cos => x.cos(),
            Exp => x.exp(),
            Floor => x.floor(),
            Ln => x.ln(),
            Log => x.log(y),
            Log2 => x.log2(),
            Log10 => x.log10(),
            Pow => x.powf(y),
            Sin => x.sin(),
            Sqrt => x.sqrt(),
            Tan => x.tan(),
            Round | Trunc => {
                let scale = 10f64.powi(y.abs() as i32);
                let scaled = if y < 0. { x / scale } else { x * scale };
                if !scaled.is_finite() {
                    return Ok(v);
                }
                let rounded = if self == Round {
                    scaled.round()
                } else {
                    scaled.trunc()
                };
                if y < 0. {
                    rounded * scale
                } else {
                    rounded / scale
                }
            }
        };
        if !n.is_finite() {
            return Err(format!("400 {} domain error or overflow", self.name()));
        }
        Ok(Value::from(n))
    }
}
