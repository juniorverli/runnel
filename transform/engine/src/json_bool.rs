//! Strict JSON boolean lookup for Runnel Transform transforms.

use std::sync::Arc;

use arrow::array::{Array, BooleanArray, StringArray};
use arrow::datatypes::{DataType, Field};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};
use datafusion_functions_json::udfs::{json_get_bool_udf, json_get_json_udf};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct StrictJsonGetBool {
    upstream: Arc<ScalarUDF>,
}

impl Default for StrictJsonGetBool {
    fn default() -> Self {
        Self {
            upstream: json_get_bool_udf(),
        }
    }
}

impl ScalarUDFImpl for StrictJsonGetBool {
    fn name(&self) -> &str {
        "json_get_bool"
    }

    fn signature(&self) -> &Signature {
        self.upstream.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.upstream.return_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let boolean = self.upstream.invoke_with_args(args.clone())?;
        let json_udf = json_get_json_udf();
        let mut json_args = args.clone();
        json_args.return_field = Arc::new(Field::new("json", DataType::Utf8, true));
        let value = json_udf
            .invoke_with_args(json_args.clone())?
            .cast_to(&DataType::Utf8, None)?;
        // Path lookup can stop before malformed trailing content. Resolve the root as well, and
        // compare it with the full input to reject both malformed and trailing content.
        json_args.args.truncate(1);
        json_args.arg_fields.truncate(1);
        let root = json_udf
            .invoke_with_args(json_args)?
            .cast_to(&DataType::Utf8, None)?;
        let input = args.args[0].cast_to(&DataType::Utf8, None)?;
        let scalar = matches!(boolean, ColumnarValue::Scalar(_))
            && matches!(value, ColumnarValue::Scalar(_));
        let len = if scalar { 1 } else { args.number_rows };
        let boolean = boolean.into_array(len)?;
        let value = value.into_array(len)?;
        let root = root.into_array(len)?;
        let input = input.into_array(len)?;
        let boolean = boolean
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("upstream boolean type");
        let value = value
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("JSON text type");
        let root = root
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("JSON text type");
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("JSON text type");
        let output = BooleanArray::from_iter((0..len).map(|i| {
            if boolean.is_null(i) || value.is_null(i) || root.is_null(i) || input.is_null(i) {
                return None;
            }
            let document = input
                .value(i)
                .trim_matches(|c| matches!(c, ' ' | '\n' | '\r' | '\t'));
            if root.value(i) != document || !matches!(value.value(i), "true" | "false") {
                return None;
            }
            Some(boolean.value(i))
        }));
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(output)))
        }
    }
}
