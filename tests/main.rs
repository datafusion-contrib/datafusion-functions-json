use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, DictionaryArray, Int32Array, Int64Array, RecordBatch, StringArray, StringViewArray, UInt8Array,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{Field, Int32Type, Int64Type, Int8Type, Schema, UInt8Type};
use datafusion::arrow::{array::StringDictionaryBuilder, datatypes::DataType};
use datafusion::assert_batches_eq;
use datafusion::common::ScalarValue;
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs};
use datafusion::prelude::SessionContext;
use datafusion_functions_json::json_field_metadata;
use datafusion_functions_json::udfs::json_get_str_udf;
use utils::{create_context, display_rows, display_val, logical_plan, run_query, run_query_params};

use crate::utils::{for_all_json_datatypes, run_query_datatype};

mod utils;

#[tokio::test]
async fn test_json_contains() {
    let expected = [
        "+------------------+-------------------------------------------+",
        "| name             | json_contains(test.json_data,Utf8(\"foo\")) |",
        "+------------------+-------------------------------------------+",
        "| object_foo       | true                                      |",
        "| object_foo_array | true                                      |",
        "| object_foo_obj   | true                                      |",
        "| object_foo_null  | true                                      |",
        "| object_bar       | false                                     |",
        "| list_foo         | false                                     |",
        "| invalid_json     | false                                     |",
        "+------------------+-------------------------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype("select name, json_contains(json_data, 'foo') from test", dt)
            .await
            .unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_json_contains_array() {
    let sql = "select json_contains('[1, 2, 3]', 2)";
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));

    let sql = "select json_contains('[1, 2, 3]', 3)";
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "false".to_string()));
}

#[tokio::test]
async fn test_json_contains_nested() {
    let sql = r#"select json_contains('[1, 2, {"foo": null}]', 2)"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));

    let sql = r#"select json_contains('[1, 2, {"foo": null}]', 2, 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));

    let sql = r#"select json_contains('[1, 2, {"foo": null}]', 2, 'bar')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "false".to_string()));
}

#[tokio::test]
async fn test_json_get_union() {
    let batches = run_query("select name, json_get(json_data, 'foo') from test")
        .await
        .unwrap();

    let expected = [
        "+------------------+--------------------------------------+",
        "| name             | json_get(test.json_data,Utf8(\"foo\")) |",
        "+------------------+--------------------------------------+",
        "| object_foo       | {str=abc}                            |",
        "| object_foo_array | {array=[1]}                          |",
        "| object_foo_obj   | {object={}}                          |",
        "| object_foo_null  | {null=}                              |",
        "| object_bar       | {null=}                              |",
        "| list_foo         | {null=}                              |",
        "| invalid_json     | {null=}                              |",
        "+------------------+--------------------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_get_array_elem() {
    let sql = "select json_get('[1, 2, 3]', 2)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=3}");
}

#[tokio::test]
async fn test_json_get_array_basic_numbers() {
    let sql = "select json_get_array('[1, 2, 3]')";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::List(_)));
    assert_eq!(value_repr, "[1, 2, 3]");
}

#[tokio::test]
async fn test_json_get_array_mixed_types() {
    let sql = r#"select json_get_array('["hello", 42, true, null, 3.14]')"#;
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::List(_)));
    assert_eq!(value_repr, r#"["hello", 42, true, null, 3.14]"#);
}

#[tokio::test]
async fn test_json_get_array_nested_objects() {
    let sql = r#"select json_get_array('[{"name": "John"}, {"age": 30}]')"#;
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::List(_)));
    assert_eq!(value_repr, r#"[{"name": "John"}, {"age": 30}]"#);
}

#[tokio::test]
async fn test_json_get_array_nested_arrays() {
    let sql = r"select json_get_array('[[1, 2], [3, 4]]')";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::List(_)));
    assert_eq!(value_repr, "[[1, 2], [3, 4]]");
}

#[tokio::test]
async fn test_json_get_array_empty() {
    let sql = "select json_get_array('[]')";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::List(_)));
    assert_eq!(value_repr, "[]");
}

#[tokio::test]
async fn test_json_get_array_invalid_json() {
    let sql = "select json_get_array('')";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::List(_)));
    assert_eq!(value_repr, "");
}

#[tokio::test]
async fn test_json_get_array_with_path() {
    let sql = r#"select json_get_array('{"items": [1, 2, 3]}', 'items')"#;
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::List(_)));
    assert_eq!(value_repr, "[1, 2, 3]");
}

#[tokio::test]
async fn test_json_get_array_all_datatypes() {
    for_all_json_datatypes(async |dt| {
        // no path argument: the whole document is the array
        let batches = run_query_datatype("select json_get_array(json_data) from test where name='list_foo'", dt)
            .await
            .unwrap();
        let (value_type, value_repr) = display_val(batches).await;
        assert!(
            matches!(value_type, DataType::List(_)),
            "unexpected type {value_type} for {dt}"
        );
        assert_eq!(value_repr, r#"["foo"]"#, "unexpected value for {dt}");

        // with a path argument
        let batches = run_query_datatype(
            "select json_get_array(json_data, 'foo') from test where name='object_foo_array'",
            dt,
        )
        .await
        .unwrap();
        let (value_type, value_repr) = display_val(batches).await;
        assert!(
            matches!(value_type, DataType::List(_)),
            "unexpected type {value_type} for {dt}"
        );
        assert_eq!(value_repr, "[1]", "unexpected value for {dt}");

        // documents which are not arrays (or not JSON at all) come back as null
        let expected = [
            "+------------------+--------------------------------------------+",
            "| name             | json_get_array(test.json_data,Utf8(\"foo\")) |",
            "+------------------+--------------------------------------------+",
            "| object_foo       |                                            |",
            "| object_foo_array | [1]                                        |",
            "| object_foo_obj   |                                            |",
            "| object_foo_null  |                                            |",
            "| object_bar       |                                            |",
            "| list_foo         |                                            |",
            "| invalid_json     |                                            |",
            "+------------------+--------------------------------------------+",
        ];
        let batches = run_query_datatype("select name, json_get_array(json_data, 'foo') from test", dt)
            .await
            .unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_json_get_array_inner_field_json_metadata() {
    let sql = r#"select json_get_array('[{"a": 1}, {"b": 2}]') as v"#;
    let batches = run_query(sql).await.unwrap();
    let schema = batches[0].schema();
    let field = schema.field(0);
    let DataType::List(inner_field) = field.data_type() else {
        panic!("expected List, got {:?}", field.data_type());
    };
    assert_json_field_metadata(inner_field.metadata());

    let array_field = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::ListArray>()
        .unwrap();
    let DataType::List(produced_inner) = array_field.data_type() else {
        panic!("expected List in produced array");
    };
    assert_json_field_metadata(produced_inner.metadata());
}

// Takes an iterator so it accepts both arrow 59's `&HashMap` and arrow 60's `&Metadata`.
fn assert_json_field_metadata<'a>(metadata: impl IntoIterator<Item = (&'a String, &'a String)>) {
    let metadata: HashMap<&str, &str> = metadata.into_iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    assert_eq!(metadata.get("ARROW:extension:name"), Some(&"arrow.json"));
    assert_eq!(metadata.get("ARROW:extension:metadata"), Some(&"{}"));
}

#[tokio::test]
async fn test_json_get_equals() {
    // DataFusion 55 coerces the JSON union against the literal, so this plans and runs without an
    // explicit cast, see https://github.com/apache/datafusion/issues/10180
    let batches = run_query(r"select name, json_get(json_data, 'foo')='abc' from test")
        .await
        .unwrap();

    let expected = [
        "+------------------+----------------------------------------------------+",
        "| name             | json_get(test.json_data,Utf8(\"foo\")) = Utf8(\"abc\") |",
        "+------------------+----------------------------------------------------+",
        "| object_foo       | true                                               |",
        "| object_foo_array |                                                    |",
        "| object_foo_obj   |                                                    |",
        "| object_foo_null  |                                                    |",
        "| object_bar       |                                                    |",
        "| list_foo         |                                                    |",
        "| invalid_json     |                                                    |",
        "+------------------+----------------------------------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_get_cast_equals() {
    let batches = run_query(r"select name, json_get(json_data, 'foo')::string='abc' from test")
        .await
        .unwrap();

    let expected = [
        "+------------------+----------------------------------------------------+",
        "| name             | json_get(test.json_data,Utf8(\"foo\")) = Utf8(\"abc\") |",
        "+------------------+----------------------------------------------------+",
        "| object_foo       | true                                               |",
        "| object_foo_array | false                                              |",
        "| object_foo_obj   | false                                              |",
        "| object_foo_null  |                                                    |",
        "| object_bar       |                                                    |",
        "| list_foo         |                                                    |",
        "| invalid_json     |                                                    |",
        "+------------------+----------------------------------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_get_str() {
    let batches = run_query("select name, json_get_str(json_data, 'foo') from test")
        .await
        .unwrap();

    let expected = [
        "+------------------+------------------------------------------+",
        "| name             | json_get_str(test.json_data,Utf8(\"foo\")) |",
        "+------------------+------------------------------------------+",
        "| object_foo       | abc                                      |",
        "| object_foo_array |                                          |",
        "| object_foo_obj   |                                          |",
        "| object_foo_null  |                                          |",
        "| object_bar       |                                          |",
        "| list_foo         |                                          |",
        "| invalid_json     |                                          |",
        "+------------------+------------------------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_get_str_equals() {
    let sql = "select name, json_get_str(json_data, 'foo')='abc' from test";
    let batches = run_query(sql).await.unwrap();

    let expected = [
        "+------------------+--------------------------------------------------------+",
        "| name             | json_get_str(test.json_data,Utf8(\"foo\")) = Utf8(\"abc\") |",
        "+------------------+--------------------------------------------------------+",
        "| object_foo       | true                                                   |",
        "| object_foo_array |                                                        |",
        "| object_foo_obj   |                                                        |",
        "| object_foo_null  |                                                        |",
        "| object_bar       |                                                        |",
        "| list_foo         |                                                        |",
        "| invalid_json     |                                                        |",
        "+------------------+--------------------------------------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_get_str_int() {
    let sql = r#"select json_get_str('["a", "b", "c"]', 1)"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "b".to_string()));

    let sql = r#"select json_get_str('["a", "b", "c"]', 3)"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, String::new()));
}

#[tokio::test]
async fn test_json_get_str_path() {
    let sql = r#"select json_get_str('{"a": {"aa": "x", "ab: "y"}, "b": []}', 'a', 'aa')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "x".to_string()));
}

#[tokio::test]
async fn test_json_get_str_null() {
    let e = run_query(r"select json_get_str('{}', null)").await.unwrap_err();

    assert_eq!(
        e.to_string(),
        "Error during planning: Unexpected argument type to 'json_get_str' at position 2, expected string or int, got Null."
    );
}

#[tokio::test]
async fn test_json_get_no_path() {
    let batches = run_query(r#"select json_get('"foo"')::string"#).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8View, "foo".to_string()));

    let batches = run_query(r"select json_get('123')::int").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int32, "123".to_string()));

    let batches = run_query(r"select json_get('true')::int").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int32, String::new()));
}

#[tokio::test]
async fn test_json_get_int() {
    let batches = run_query(r"select json_get_int('[1, 2, 3]', 1)").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, "2".to_string()));
}

#[tokio::test]
async fn test_json_get_int_string_parse() {
    // string containing int
    let batches = run_query(r#"select json_get_int('{"foo": "123"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, "123".to_string()));

    // negative string
    let batches = run_query(r#"select json_get_int('{"foo": "-42"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, "-42".to_string()));

    // non-numeric string returns null
    let batches = run_query(r#"select json_get_int('{"foo": "abc"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, String::new()));

    // float string returns null (not a valid int)
    let batches = run_query(r#"select json_get_int('{"foo": "1.5"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, String::new()));
}

/// A JSON float with an integral value reads as that integer. A fractional value, a value outside
/// the `i64` range, and everything else that is not an integer stay NULL.
#[tokio::test]
async fn test_json_get_int_integral_float() {
    let cases = [
        ("1.0", "1"),
        ("-2.0", "-2"),
        ("-0.0", "0"),
        ("2e3", "2000"),
        ("1.5E1", "15"),
        ("-9.2233720368547748e18", "-9223372036854774784"),
        ("1.5", ""),
        ("-0.5", ""),
        ("1e300", ""),
        // rounds to 2^63, one past `i64::MAX`
        ("9.223372036854776e18", ""),
        // decoded by jiter as a `BigInt`, outside the `i64` range
        ("123456789012345678901234567890", ""),
        // unchanged: integers and numeric strings
        ("42", "42"),
        ("-9223372036854775808", "-9223372036854775808"),
        (r#""42""#, "42"),
        (r#""1.0""#, ""),
        ("true", ""),
        ("null", ""),
        ("[1.0]", ""),
    ];
    for (value, want) in cases {
        let doc = format!(r#"{{"foo": {value}}}"#);
        for sql in [
            format!("select json_get_int('{doc}', 'foo')"),
            format!("select cast(json_get('{doc}', 'foo') as bigint)"),
            format!("select ('{doc}' -> 'foo')::bigint"),
        ] {
            let batches = run_query(&sql).await.unwrap();
            assert_eq!(display_val(batches).await, (DataType::Int64, want.to_string()), "{sql}");
        }
    }

    // a narrowing cast still applies on top of the integer
    let batches = run_query(r#"select ('{"foo": 7.0}' -> 'foo')::int"#).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int32, "7".to_string()));
}

#[tokio::test]
async fn test_json_get_large_int() {
    // jiter returns these as `BigInt` even though they fit in i64, they must not be lost
    let sql = r#"select json_get('{"foo": 1753200000000000000}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=1753200000000000000}");

    // the i64 bounds themselves
    let sql = r#"select json_get('{"foo": 9223372036854775807}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await.1, "{int=9223372036854775807}");

    let sql = r#"select json_get('{"foo": -9223372036854775808}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await.1, "{int=-9223372036854775808}");

    let sql = r#"select json_get_int('{"foo": 9223372036854775807}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(
        display_val(batches).await,
        (DataType::Int64, "9223372036854775807".to_string())
    );
}

#[tokio::test]
async fn test_json_get_out_of_range_int() {
    // integers outside i64 range have no representation in the JSON union, they're returned as
    // null rather than panicking (or silently losing precision as a float)
    let sql = r#"select json_get('{"foo": 18446744073709551615}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{null=}");

    // below i64::MIN
    let sql = r#"select json_get('{"foo": -9223372036854775809}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await.1, "{null=}");

    // casts of the null union stay null rather than erroring
    let sql = r#"select json_get('{"foo": 18446744073709551615}', 'foo')::int"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int32, String::new()));

    // a string cast reads the number's JSON text, so it keeps the digits
    let sql = r#"select json_get('{"foo": 18446744073709551615}', 'foo')::string"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(
        display_val(batches).await,
        (DataType::Utf8View, "18446744073709551615".to_string())
    );
}

#[tokio::test]
async fn test_json_get_out_of_range_int_neighbours() {
    // an out-of-range int must only null out its own row, not poison the rest of the batch
    let sql = "select json_get(v, 0) from (values ('[1]'), ('[18446744073709551615]'), ('[3]')) t(v)";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+------------------------+",
        "| json_get(t.v,Int64(0)) |",
        "+------------------------+",
        "| {int=1}                |",
        "| {null=}                |",
        "| {int=3}                |",
        "+------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_get_out_of_range_int_typed() {
    // json_get_int can't represent it either
    let sql = r#"select json_get_int('{"foo": 18446744073709551615}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, String::new()));

    // json_get_float is lossy but returns a value
    let sql = r#"select json_get_float('{"foo": 18446744073709551615}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(
        display_val(batches).await,
        (DataType::Float64, "1.8446744073709552e19".to_string())
    );

    // json_as_text reads the raw slice, so it stays exact
    let sql = r#"select json_as_text('{"foo": 18446744073709551615}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(
        display_val(batches).await,
        (DataType::Utf8, "18446744073709551615".to_string())
    );
}

#[tokio::test]
async fn test_json_get_float_string_parse() {
    // string containing float
    let batches = run_query(r#"select json_get_float('{"foo": "1.5"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Float64, "1.5".to_string()));

    // string containing int parses as float
    let batches = run_query(r#"select json_get_float('{"foo": "42"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Float64, "42.0".to_string()));

    // non-numeric string returns null
    let batches = run_query(r#"select json_get_float('{"foo": "abc"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Float64, String::new()));
}

#[tokio::test]
async fn test_json_get_negative_number() {
    let sql = r#"select json_get_int('{"foo": -42}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, "-42".to_string()));

    let sql = r#"select json_get_float('{"foo": -4.2}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Float64, "-4.2".to_string()));

    // negative int read as a float
    let sql = r#"select json_get_float('{"foo": -42}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Float64, "-42.0".to_string()));

    // a negative float is still not an int
    let sql = r#"select json_get_int('{"foo": -4.2}', 'foo')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, String::new()));

    // negative numbers nested behind a path
    let sql = r#"select json_get_int('{"foo": [1, {"bar": -7}]}', 'foo', 1, 'bar')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, "-7".to_string()));
}

#[tokio::test]
async fn test_json_get_bool_string_parse() {
    // string "true"
    let batches = run_query(r#"select json_get_bool('{"foo": "true"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));

    // string "false"
    let batches = run_query(r#"select json_get_bool('{"foo": "false"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "false".to_string()));

    // non-bool string returns null
    let batches = run_query(r#"select json_get_bool('{"foo": "abc"}', 'foo')"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, String::new()));
}

#[tokio::test]
async fn test_json_get_path() {
    let batches = run_query(r#"select json_get('{"i": 19}', 'i')::int<20"#).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));
}

#[tokio::test]
async fn test_json_get_cast_int() {
    let sql = r#"select json_get('{"foo": 42}', 'foo')::int"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int32, "42".to_string()));

    // floats not allowed
    let sql = r#"select json_get('{"foo": 4.2}', 'foo')::int"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int32, String::new()));
}

#[tokio::test]
async fn test_json_get_cast_int_path() {
    let sql = r#"select json_get('{"foo": [null, {"x": false, "bar": 73}}', 'foo', 1, 'bar')::int"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int32, "73".to_string()));
}

#[tokio::test]
async fn test_json_get_int_lookup() {
    let sql = "select str_key, json_data from other where json_get_int(json_data, str_key) is not null";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+---------+---------------+",
        "| str_key | json_data     |",
        "+---------+---------------+",
        "| foo     |  {\"foo\": 42}  |",
        "+---------+---------------+",
    ];
    assert_batches_eq!(expected, &batches);

    // lookup by int
    let sql = "select int_key, json_data from other where json_get_int(json_data, int_key) is not null";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+---------+-----------+",
        "| int_key | json_data |",
        "+---------+-----------+",
        "| 0       |  [42]     |",
        "+---------+-----------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_get_float() {
    let batches = run_query("select json_get_float('[1.5]', 0)").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Float64, "1.5".to_string()));

    // coerce int to float
    let batches = run_query("select json_get_float('[1]', 0)").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Float64, "1.0".to_string()));
}

#[tokio::test]
async fn test_json_get_cast_float() {
    let sql = r#"select json_get('{"foo": 4.2e2}', 'foo')::float"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Float32, "420.0".to_string()));
}

#[tokio::test]
async fn test_json_get_cast_numeric() {
    let sql = r#"select json_get('{"foo": 4.2e2}', 'foo')::numeric"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(
        display_val(batches).await,
        (DataType::Decimal128(38, 10), "420.0000000000".to_string())
    );
}

#[tokio::test]
async fn test_json_get_cast_numeric_equals() {
    let sql = r#"select json_get('{"foo": 420}', 'foo')::numeric = 420"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));
}

#[tokio::test]
async fn test_json_get_bool() {
    let batches = run_query("select json_get_bool('[true]', 0)").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));

    let batches = run_query(r#"select json_get_bool('{"": false}', '')"#).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "false".to_string()));
}

#[tokio::test]
async fn test_json_get_cast_bool() {
    let sql = r#"select json_get('{"foo": true}', 'foo')::bool"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));
}

#[tokio::test]
async fn test_json_get_json() {
    let batches = run_query("select name, json_get_json(json_data, 'foo') from test")
        .await
        .unwrap();

    let expected = [
        "+------------------+-------------------------------------------+",
        "| name             | json_get_json(test.json_data,Utf8(\"foo\")) |",
        "+------------------+-------------------------------------------+",
        "| object_foo       | \"abc\"                                     |",
        "| object_foo_array | [1]                                       |",
        "| object_foo_obj   | {}                                        |",
        "| object_foo_null  | null                                      |",
        "| object_bar       |                                           |",
        "| list_foo         |                                           |",
        "| invalid_json     |                                           |",
        "+------------------+-------------------------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_get_json_float() {
    let sql = r#"select json_get_json('{"x": 4.2e-1}', 'x')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "4.2e-1".to_string()));
}

#[tokio::test]
async fn test_json_get_json_json_metadata() {
    let sql = r#"select json_get_json('{"x": [1, 2]}', 'x') as v"#;
    let batches = run_query(sql).await.unwrap();
    let schema = batches[0].schema();
    let field = schema.field(0);
    assert_json_field_metadata(field.metadata());
}

#[tokio::test]
async fn test_json_length_array() {
    let sql = "select json_length('[1, 2, 3]')";
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::UInt64, "3".to_string()));
}

#[tokio::test]
async fn test_json_length_object() {
    let sql = r#"select json_length('{"a": 1, "b": 2, "c": 3}')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::UInt64, "3".to_string()));

    let sql = r"select json_length('{}')";
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::UInt64, "0".to_string()));
}

#[tokio::test]
async fn test_json_length_string() {
    let sql = r#"select json_length('"foobar"')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::UInt64, String::new()));
}

#[tokio::test]
async fn test_json_length_object_nested() {
    let sql = r#"select json_length('{"a": 1, "b": 2, "c": [1, 2]}', 'c')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::UInt64, "2".to_string()));

    let sql = r#"select json_length('{"a": 1, "b": 2, "c": []}', 'b')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::UInt64, String::new()));
}

#[tokio::test]
async fn test_json_contains_large() {
    let expected = [
        "+----------+",
        "| count(*) |",
        "+----------+",
        "| 4        |",
        "+----------+",
    ];

    let batches = run_query_datatype(
        "select count(*) from test where json_contains(json_data, 'foo')",
        &DataType::LargeUtf8,
    )
    .await
    .unwrap();
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_contains_large_vec() {
    let expected = [
        "+----------+",
        "| count(*) |",
        "+----------+",
        "| 0        |",
        "+----------+",
    ];

    let batches = run_query_datatype(
        "select count(*) from test where json_contains(json_data, name)",
        &DataType::LargeUtf8,
    )
    .await
    .unwrap();
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_contains_large_both() {
    let expected = [
        "+----------+",
        "| count(*) |",
        "+----------+",
        "| 0        |",
        "+----------+",
    ];

    let batches = run_query_datatype(
        "select count(*) from test where json_contains(json_data, json_data)",
        &DataType::LargeUtf8,
    )
    .await
    .unwrap();
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_contains_large_params() {
    let expected = [
        "+----------+",
        "| count(*) |",
        "+----------+",
        "| 4        |",
        "+----------+",
    ];

    let sql = "select count(*) from test where json_contains(json_data, 'foo')";
    let params = vec![ScalarValue::LargeUtf8(Some("foo".to_string()))];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_params(sql, dt, params.clone()).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_json_contains_large_both_params() {
    let expected = [
        "+----------+",
        "| count(*) |",
        "+----------+",
        "| 4        |",
        "+----------+",
    ];

    let sql = "select count(*) from test where json_contains(json_data, 'foo')";
    let params = vec![ScalarValue::LargeUtf8(Some("foo".to_string()))];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_params(sql, dt, params.clone()).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_json_length_vec() {
    let sql = r"select name, json_len(json_data) as len from test";

    let expected = [
        "+------------------+-----+",
        "| name             | len |",
        "+------------------+-----+",
        "| object_foo       | 1   |",
        "| object_foo_array | 1   |",
        "| object_foo_obj   | 1   |",
        "| object_foo_null  | 1   |",
        "| object_bar       | 1   |",
        "| list_foo         | 1   |",
        "| invalid_json     |     |",
        "+------------------+-----+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_no_args() {
    let err = run_query(r"select json_len()").await.unwrap_err();
    assert!(err
        .to_string()
        .contains("No function matches the given name and argument types 'json_length()'."));
}

#[test]
fn test_json_get_utf8() {
    let json_get_str = json_get_str_udf();
    let args = &[
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            r#"{"a": {"aa": "x", "ab: "y"}, "b": []}"#.to_string(),
        ))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("a".to_string()))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("aa".to_string()))),
    ];

    let ColumnarValue::Scalar(sv) = json_get_str
        .invoke_with_args(ScalarFunctionArgs {
            args: args.to_vec(),
            arg_fields: vec![
                Arc::new(Field::new("arg_1", DataType::LargeUtf8, false)),
                Arc::new(Field::new("arg_2", DataType::LargeUtf8, false)),
                Arc::new(Field::new("arg_3", DataType::LargeUtf8, false)),
            ],
            number_rows: 1,
            return_field: Arc::new(Field::new("ret_field", DataType::Utf8, false).with_metadata(json_field_metadata())),
            config_options: Arc::new(ConfigOptions::default()),
        })
        .unwrap()
    else {
        panic!("expected scalar")
    };

    assert_eq!(sv, ScalarValue::Utf8(Some("x".to_string())));
}

#[test]
fn test_json_get_large_utf8() {
    let json_get_str = json_get_str_udf();
    let args = &[
        ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some(
            r#"{"a": {"aa": "x", "ab: "y"}, "b": []}"#.to_string(),
        ))),
        ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some("a".to_string()))),
        ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some("aa".to_string()))),
    ];

    let ColumnarValue::Scalar(sv) = json_get_str
        .invoke_with_args(ScalarFunctionArgs {
            args: args.to_vec(),
            arg_fields: vec![
                Arc::new(Field::new("arg_1", DataType::LargeUtf8, false)),
                Arc::new(Field::new("arg_2", DataType::LargeUtf8, false)),
                Arc::new(Field::new("arg_3", DataType::LargeUtf8, false)),
            ],
            number_rows: 1,
            return_field: Arc::new(
                Field::new("ret_field", DataType::LargeUtf8, false).with_metadata(json_field_metadata()),
            ),
            config_options: Arc::new(ConfigOptions::default()),
        })
        .unwrap()
    else {
        panic!("expected scalar")
    };

    assert_eq!(sv, ScalarValue::LargeUtf8(Some("x".to_string())));
}

/// A `NullArray` input (Arrow `DataType::Null`, as opposed to a string array containing null
/// values) must yield an all-null result rather than erroring with "unexpected json array type
/// Null". This mirrors the runtime condition where a column declared as a string type
/// materialises as a `NullArray` for a given batch.
#[test]
fn test_json_as_text_null_array_scalar_path() {
    use datafusion::arrow::array::NullArray;
    use datafusion_functions_json::udfs::json_as_text_udf;

    let udf = json_as_text_udf();
    let attributes: ArrayRef = Arc::new(NullArray::new(3)); // DataType::Null

    let ColumnarValue::Array(result) = udf
        .invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(attributes),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("client_name".into()))),
            ],
            arg_fields: vec![
                Arc::new(Field::new("attributes", DataType::Null, true)),
                Arc::new(Field::new("path", DataType::Utf8, true)),
            ],
            number_rows: 3,
            return_field: Arc::new(Field::new("result", DataType::Utf8, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
        .unwrap()
    else {
        panic!("expected array")
    };

    assert_eq!(result.len(), 3);
    assert_eq!(result.null_count(), 3);
    assert_eq!(result.data_type(), &DataType::Utf8);
}

/// As above but exercising the array/array-path kernel (`invoke_array_array`): both the JSON
/// argument and the path argument are arrays, with the JSON argument being a `NullArray`.
#[test]
fn test_json_get_int_null_array_array_path() {
    use datafusion::arrow::array::{Int64Array, NullArray, StringArray};
    use datafusion_functions_json::udfs::json_get_int_udf;

    let udf = json_get_int_udf();
    let attributes: ArrayRef = Arc::new(NullArray::new(2)); // DataType::Null
    let paths: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));

    let ColumnarValue::Array(result) = udf
        .invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(attributes), ColumnarValue::Array(paths)],
            arg_fields: vec![
                Arc::new(Field::new("attributes", DataType::Null, true)),
                Arc::new(Field::new("path", DataType::Utf8, true)),
            ],
            number_rows: 2,
            return_field: Arc::new(Field::new("result", DataType::Int64, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
        .unwrap()
    else {
        panic!("expected array")
    };

    assert_eq!(result.len(), 2);
    assert_eq!(result.null_count(), 2);
    assert_eq!(result.as_any().downcast_ref::<Int64Array>().unwrap().len(), 2);
}

/// `json_get` returns the JSON union type; a `NullArray` input must round-trip to an all-null
/// union result.
#[test]
fn test_json_get_null_array_union_return() {
    use datafusion::arrow::array::{NullArray, UnionArray};
    use datafusion_functions_json::udfs::json_get_udf;

    let udf = json_get_udf();
    let attributes: ArrayRef = Arc::new(NullArray::new(4)); // DataType::Null

    // json_get returns the JSON union type; derive it from the udf rather than hard-coding it.
    // The declared (plan-time) type is a string even though the runtime array is a NullArray.
    let return_type = udf.return_type(&[DataType::Utf8, DataType::Utf8]).unwrap();

    let ColumnarValue::Array(result) = udf
        .invoke_with_args(ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(attributes),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("a".into()))),
            ],
            arg_fields: vec![
                Arc::new(Field::new("attributes", DataType::Null, true)),
                Arc::new(Field::new("path", DataType::Utf8, true)),
            ],
            number_rows: 4,
            return_field: Arc::new(Field::new("result", return_type, true).with_metadata(json_field_metadata())),
            config_options: Arc::new(ConfigOptions::default()),
        })
        .unwrap()
    else {
        panic!("expected array")
    };

    // A union array encodes nulls via the "null" union member (type id 0), not a null buffer,
    // so check that every row points at the null member rather than relying on null_count().
    assert_eq!(result.len(), 4);
    let union = result.as_any().downcast_ref::<UnionArray>().unwrap();
    assert!(union.type_ids().iter().all(|&id| id == 0), "expected all-null union");
}

#[tokio::test]
async fn test_json_get_union_scalar() {
    let sql = r#"select json_get(json_get('{"x": {"y": 1}}', 'x'), 'y') as v"#;
    let expected = [
        "+---------+",
        "| v       |",
        "+---------+",
        "| {int=1} |",
        "+---------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_json_as_text_nested_json_string() {
    let sql = r#"select json_as_text(json_as_text('{"user_id":"{\"device_id\":\"abc\"}"}', 'user_id'), 'device_id')"#;
    let batches = run_query(sql).await.unwrap();

    assert_eq!(display_val(batches).await, (DataType::Utf8, "abc".to_string()));
}

#[tokio::test]
async fn test_json_get_str_nested_json_string() {
    let sql = r#"select json_get_str(json_as_text('{"user_id":"{\"device_id\":\"abc\"}"}', 'user_id'), 'device_id')"#;
    let batches = run_query(sql).await.unwrap();

    assert_eq!(display_val(batches).await, (DataType::Utf8, "abc".to_string()));
}

#[tokio::test]
async fn test_json_get_nested_collapsed() {
    let sql = "select name, json_get(json_get(json_data, 'foo'), 0) as v from test";
    let expected = [
        "+------------------+---------+",
        "| name             | v       |",
        "+------------------+---------+",
        "| object_foo       | {null=} |",
        "| object_foo_array | {int=1} |",
        "| object_foo_obj   | {null=} |",
        "| object_foo_null  | {null=} |",
        "| object_bar       | {null=} |",
        "| list_foo         | {null=} |",
        "| invalid_json     | {null=} |",
        "+------------------+---------+",
    ];

    let expected_dict = [
        "+------------------+---------+",
        "| name             | v       |",
        "+------------------+---------+",
        "| object_foo       |         |",
        "| object_foo_array | {int=1} |",
        "| object_foo_obj   |         |",
        "| object_foo_null  |         |",
        "| object_bar       |         |",
        "| list_foo         |         |",
        "| invalid_json     |         |",
        "+------------------+---------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();

        if matches!(dt, DataType::Dictionary(_, _)) {
            assert_batches_eq!(expected_dict, &batches);
        } else {
            assert_batches_eq!(expected, &batches);
        }
    })
    .await;
}

#[tokio::test]
async fn test_json_get_cte() {
    // avoid auto-un-nesting with a CTE
    let sql = r"
        with t as (select name, json_get(json_data, 'foo') j from test)
        select name, json_get(j, 0) v from t
    ";
    let expected = [
        "+------------------+---------+",
        "| name             | v       |",
        "+------------------+---------+",
        "| object_foo       | {null=} |",
        "| object_foo_array | {int=1} |",
        "| object_foo_obj   | {null=} |",
        "| object_foo_null  | {null=} |",
        "| object_bar       | {null=} |",
        "| list_foo         | {null=} |",
        "| invalid_json     | {null=} |",
        "+------------------+---------+",
    ];

    let expected_dict = [
        "+------------------+---------+",
        "| name             | v       |",
        "+------------------+---------+",
        "| object_foo       |         |",
        "| object_foo_array | {int=1} |",
        "| object_foo_obj   |         |",
        "| object_foo_null  |         |",
        "| object_bar       |         |",
        "| list_foo         |         |",
        "| invalid_json     |         |",
        "+------------------+---------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();

        if matches!(dt, DataType::Dictionary(_, _)) {
            assert_batches_eq!(expected_dict, &batches);
        } else {
            assert_batches_eq!(expected, &batches);
        }
    })
    .await;
}

#[tokio::test]
async fn test_plan_json_get_cte() {
    // avoid auto-unnesting with a CTE
    let sql = r"
        explain
        with t as (select name, json_get(json_data, 'foo') j from test)
        select name, json_get(j, 0) v from t
    ";
    let expected = [
        "Projection: t.name, __datafusion_extracted_1 AS v",
        "  SubqueryAlias: t",
        "    Projection: test.name, json_get(json_get(test.json_data, Utf8(\"foo\")), Int64(0)) AS __datafusion_extracted_1",
        "      TableScan: test projection=[name, json_data]",
    ];

    let plan_lines = logical_plan(sql).await;
    assert_eq!(plan_lines, expected);
}

#[tokio::test]
async fn test_json_get_unnest() {
    let sql = "select name, json_get(json_get(json_data, 'foo'), 0) v from test";

    let expected = [
        "+------------------+---------+",
        "| name             | v       |",
        "+------------------+---------+",
        "| object_foo       | {null=} |",
        "| object_foo_array | {int=1} |",
        "| object_foo_obj   | {null=} |",
        "| object_foo_null  | {null=} |",
        "| object_bar       | {null=} |",
        "| list_foo         | {null=} |",
        "| invalid_json     | {null=} |",
        "+------------------+---------+",
    ];

    let expected_dict = [
        "+------------------+---------+",
        "| name             | v       |",
        "+------------------+---------+",
        "| object_foo       |         |",
        "| object_foo_array | {int=1} |",
        "| object_foo_obj   |         |",
        "| object_foo_null  |         |",
        "| object_bar       |         |",
        "| list_foo         |         |",
        "| invalid_json     |         |",
        "+------------------+---------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();

        if matches!(dt, DataType::Dictionary(_, _)) {
            assert_batches_eq!(expected_dict, &batches);
        } else {
            assert_batches_eq!(expected, &batches);
        }
    })
    .await;
}

#[tokio::test]
async fn test_plan_json_get_unnest() {
    let sql = "explain select json_get(json_get(json_data, 'foo'), 0) v from test";
    let expected = [
        "Projection: json_get(test.json_data, Utf8(\"foo\"), Int64(0)) AS v",
        "  TableScan: test projection=[json_data]",
    ];

    let plan_lines = logical_plan(sql).await;
    assert_eq!(plan_lines, expected);
}

#[tokio::test]
async fn test_json_get_int_unnest() {
    let sql = "select name, json_get(json_get(json_data, 'foo'), 0)::int v from test";

    let expected = [
        "+------------------+---+",
        "| name             | v |",
        "+------------------+---+",
        "| object_foo       |   |",
        "| object_foo_array | 1 |",
        "| object_foo_obj   |   |",
        "| object_foo_null  |   |",
        "| object_bar       |   |",
        "| list_foo         |   |",
        "| invalid_json     |   |",
        "+------------------+---+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_plan_json_get_int_unnest() {
    let sql = "explain select json_get(json_get(json_data, 'foo'), 0)::int v from test";
    let expected = [
        "Projection: CAST(json_get_int(test.json_data, Utf8(\"foo\"), Int64(0)) AS Int32) AS v",
        "  TableScan: test projection=[json_data]",
    ];

    let plan_lines = logical_plan(sql).await;
    assert_eq!(plan_lines, expected);
}

#[tokio::test]
async fn test_multiple_lookup_arrays() {
    let sql = "select json_get(json_data, str_key1, str_key2) v from more_nested";
    let err = run_query(sql).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "Execution error: More than 1 path element is not supported when querying JSON using an array."
    );
}

#[tokio::test]
async fn test_json_get_union_array_nested() {
    let sql = "select json_get(json_get(json_data, str_key1), str_key2) v from more_nested";
    let expected = [
        "+-------------+",
        "| v           |",
        "+-------------+",
        "| {array=[0]} |",
        "| {null=}     |",
        "| {null=}     |",
        "+-------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_plan_json_get_union_array_nested() {
    let sql = "explain select json_get(json_get(json_data, str_key1), str_key2) v from more_nested";
    // json_get is not un-nested because lookup types are not literals
    let expected = [
        "Projection: json_get(json_get(more_nested.json_data, more_nested.str_key1), more_nested.str_key2) AS v",
        "  TableScan: more_nested projection=[json_data, str_key1, str_key2]",
    ];

    let plan_lines = logical_plan(sql).await;
    assert_eq!(plan_lines, expected);
}

#[tokio::test]
async fn test_json_get_union_array_skip_double_nested() {
    let sql =
        "select json_data, json_get_int(json_get(json_get(json_data, str_key1), str_key2), int_key) v from more_nested";
    let expected = [
        "+--------------------------+---+",
        "| json_data                | v |",
        "+--------------------------+---+",
        "|  {\"foo\": {\"bar\": [0]}}   | 0 |",
        "|  {\"foo\": {\"bar\": [1]}}   |   |",
        "|  {\"foo\": {\"bar\": null}}  |   |",
        "+--------------------------+---+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_arrow() {
    let sql = "select name, json_data->'foo' from test";

    let expected = [
        "+------------------+--------------------+",
        "| name             | json_data -> 'foo' |",
        "+------------------+--------------------+",
        "| object_foo       | {str=abc}          |",
        "| object_foo_array | {array=[1]}        |",
        "| object_foo_obj   | {object={}}        |",
        "| object_foo_null  | {null=}            |",
        "| object_bar       | {null=}            |",
        "| list_foo         | {null=}            |",
        "| invalid_json     | {null=}            |",
        "+------------------+--------------------+",
    ];

    let expected_dict = [
        "+------------------+--------------------+",
        "| name             | json_data -> 'foo' |",
        "+------------------+--------------------+",
        "| object_foo       | {str=abc}          |",
        "| object_foo_array | {array=[1]}        |",
        "| object_foo_obj   | {object={}}        |",
        "| object_foo_null  |                    |",
        "| object_bar       |                    |",
        "| list_foo         |                    |",
        "| invalid_json     |                    |",
        "+------------------+--------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        if matches!(dt, DataType::Dictionary(_, _)) {
            assert_batches_eq!(expected_dict, &batches);
        } else {
            assert_batches_eq!(expected, &batches);
        }
    })
    .await;
}

#[tokio::test]
async fn test_plan_arrow() {
    let lines = logical_plan(r"explain select json_data->'foo' from test").await;

    let expected = [
        "Projection: json_get(test.json_data, Utf8(\"foo\")) AS json_data -> 'foo'",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_long_arrow() {
    let sql = "select name, json_data->>'foo' from test";

    let expected = [
        "+------------------+---------------------+",
        "| name             | json_data ->> 'foo' |",
        "+------------------+---------------------+",
        "| object_foo       | abc                 |",
        "| object_foo_array | [1]                 |",
        "| object_foo_obj   | {}                  |",
        "| object_foo_null  |                     |",
        "| object_bar       |                     |",
        "| list_foo         |                     |",
        "| invalid_json     |                     |",
        "+------------------+---------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_plan_long_arrow() {
    let lines = logical_plan(r"explain select json_data->>'foo' from test").await;

    let expected = [
        "Projection: json_as_text(test.json_data, Utf8(\"foo\")) AS json_data ->> 'foo'",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_long_arrow_eq_str() {
    let sql = r"select name, (json_data->>'foo')='abc' from test";

    let expected = [
        "+------------------+-----------------------------------+",
        "| name             | json_data ->> 'foo' = Utf8(\"abc\") |",
        "+------------------+-----------------------------------+",
        "| object_foo       | true                              |",
        "| object_foo_array | false                             |",
        "| object_foo_obj   | false                             |",
        "| object_foo_null  |                                   |",
        "| object_bar       |                                   |",
        "| list_foo         |                                   |",
        "| invalid_json     |                                   |",
        "+------------------+-----------------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

/// Test column name / alias creation with a cast in the needle / key
#[tokio::test]
async fn test_arrow_cast_key_text() {
    let sql = r#"select ('{"foo": 42}'->>('foo'::text))"#;

    let expected = [
        "+-------------------------+",
        "| '{\"foo\": 42}' ->> 'foo' |",
        "+-------------------------+",
        "| 42                      |",
        "+-------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_arrow_cast_int() {
    let sql = r#"select ('{"foo": 42}'->'foo')::int"#;

    let expected = [
        "+------------------------+",
        "| '{\"foo\": 42}' -> 'foo' |",
        "+------------------------+",
        "| 42                     |",
        "+------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
        assert_eq!(display_val(batches).await, (DataType::Int32, "42".to_string()));
    })
    .await;
}

#[tokio::test]
async fn test_plan_arrow_cast_int() {
    let lines = logical_plan(r"explain select (json_data->'foo')::int from test").await;

    let expected = [
        "Projection: CAST(json_get_int(test.json_data, Utf8(\"foo\")) AS Int32) AS json_data -> 'foo'",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_plan_try_cast_int() {
    let lines = logical_plan(r"explain select try_cast((json_data->'foo') as bigint) from test").await;

    let expected = [
        "Projection: json_get_int(test.json_data, Utf8(\"foo\")) AS json_data -> 'foo'",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_try_cast_int() {
    let sql = r#"select try_cast(('{"foo": 42}'->'foo') as bigint)"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, "42".to_string()));
}

#[tokio::test]
async fn test_try_cast_wrong_type_is_null() {
    // json_get_int yields NULL for a value that is not an integer, which is what TRY_CAST asks for
    let sql = r#"select try_cast(('{"foo": "not an int"}'->'foo') as bigint)"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, String::new()));
}

#[tokio::test]
async fn test_plan_arrow_cast_fn_int() {
    let lines = logical_plan(r"explain select arrow_cast((json_data->'foo'), 'Int64') from test").await;

    let expected = [
        "Projection: json_get_int(test.json_data, Utf8(\"foo\")) AS arrow_cast(json_data -> 'foo',Utf8(\"Int64\"))",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_plan_arrow_try_cast_fn_int() {
    let lines = logical_plan(r"explain select arrow_try_cast((json_data->'foo'), 'Int64') from test").await;

    let expected = [
        "Projection: json_get_int(test.json_data, Utf8(\"foo\")) AS arrow_try_cast(json_data -> 'foo',Utf8(\"Int64\"))",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_arrow_cast_fn_int() {
    let sql = r#"select arrow_cast(('{"foo": 42}'->'foo'), 'Int64')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Int64, "42".to_string()));
}

#[tokio::test]
async fn test_arrow_try_cast_fn_str() {
    let sql = r#"select arrow_try_cast(('{"foo": "bar"}'->'foo'), 'Utf8')"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "bar".to_string()));
}

/// `arrow_cast` names an exact Arrow type. A type no accessor returns exactly is still folded, so
/// the union is not materialized, but the cast to that type is kept so the output type is the one
/// that was named.
#[tokio::test]
async fn test_plan_arrow_cast_fn_narrowing_type_keeps_cast() {
    let lines = logical_plan(r"explain select arrow_cast((json_data->'foo'), 'Int32') from test").await;

    let expected = [
        "Projection: CAST(json_get_int(test.json_data, Utf8(\"foo\")) AS Int32) AS arrow_cast(json_data -> 'foo',Utf8(\"Int32\"))",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_arrow_double_nested() {
    let sql = "select name, json_data->'foo'->0 from test";

    let expected = [
        "+------------------+-------------------------+",
        "| name             | json_data -> 'foo' -> 0 |",
        "+------------------+-------------------------+",
        "| object_foo       | {null=}                 |",
        "| object_foo_array | {int=1}                 |",
        "| object_foo_obj   | {null=}                 |",
        "| object_foo_null  | {null=}                 |",
        "| object_bar       | {null=}                 |",
        "| list_foo         | {null=}                 |",
        "| invalid_json     | {null=}                 |",
        "+------------------+-------------------------+",
    ];

    let expected_dict = [
        "+------------------+-------------------------+",
        "| name             | json_data -> 'foo' -> 0 |",
        "+------------------+-------------------------+",
        "| object_foo       |                         |",
        "| object_foo_array | {int=1}                 |",
        "| object_foo_obj   |                         |",
        "| object_foo_null  |                         |",
        "| object_bar       |                         |",
        "| list_foo         |                         |",
        "| invalid_json     |                         |",
        "+------------------+-------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        if matches!(dt, DataType::Dictionary(_, _)) {
            assert_batches_eq!(expected_dict, &batches);
        } else {
            assert_batches_eq!(expected, &batches);
        }
    })
    .await;
}

#[tokio::test]
async fn test_plan_arrow_double_nested() {
    let lines = logical_plan(r"explain select json_data->'foo'->0 from test").await;

    let expected = [
        "Projection: json_get(test.json_data, Utf8(\"foo\"), Int64(0)) AS json_data -> 'foo' -> 0",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_double_arrow_double_nested() {
    let sql = "select name, json_data->>'foo'->>0 from test";
    let expected = [
        "+------------------+---------------------------+",
        "| name             | json_data ->> 'foo' ->> 0 |",
        "+------------------+---------------------------+",
        "| object_foo       |                           |",
        "| object_foo_array | 1                         |",
        "| object_foo_obj   |                           |",
        "| object_foo_null  |                           |",
        "| object_bar       |                           |",
        "| list_foo         |                           |",
        "| invalid_json     |                           |",
        "+------------------+---------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_plan_double_arrow_double_nested() {
    let lines = logical_plan(r"explain select json_data->>'foo'->>0 from test").await;

    let expected = [
        "Projection: json_as_text(json_as_text(test.json_data, Utf8(\"foo\")), Int64(0)) AS json_data ->> 'foo' ->> 0",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_arrow_double_nested_cast() {
    let sql = "select name, (json_data->'foo'->0)::int from test";
    let expected = [
        "+------------------+-------------------------+",
        "| name             | json_data -> 'foo' -> 0 |",
        "+------------------+-------------------------+",
        "| object_foo       |                         |",
        "| object_foo_array | 1                       |",
        "| object_foo_obj   |                         |",
        "| object_foo_null  |                         |",
        "| object_bar       |                         |",
        "| list_foo         |                         |",
        "| invalid_json     |                         |",
        "+------------------+-------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_plan_arrow_double_nested_cast() {
    let lines = logical_plan(r"explain select (json_data->'foo'->0)::int from test").await;

    let expected = [
        "Projection: CAST(json_get_int(test.json_data, Utf8(\"foo\"), Int64(0)) AS Int32) AS json_data -> 'foo' -> 0",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_double_arrow_double_nested_cast() {
    let sql = "select name, (json_data->>'foo'->>0)::int from test";
    let expected = [
        "+------------------+---------------------------+",
        "| name             | json_data ->> 'foo' ->> 0 |",
        "+------------------+---------------------------+",
        "| object_foo       |                           |",
        "| object_foo_array | 1                         |",
        "| object_foo_obj   |                           |",
        "| object_foo_null  |                           |",
        "| object_bar       |                           |",
        "| list_foo         |                           |",
        "| invalid_json     |                           |",
        "+------------------+---------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_plan_double_arrow_double_nested_cast() {
    let lines = logical_plan(r"explain select (json_data->>'foo'->>0)::int from test").await;

    // NB: json_as_text(..)::int is NOT the same as `json_get_int(..)`, hence the cast is not rewritten.
    // The cast is planned around the aliased `->>`, so the alias, and with it the column name, is
    // inside the cast.
    let expected = [
        "Projection: CAST(json_as_text(json_as_text(test.json_data, Utf8(\"foo\")), Int64(0)) AS json_data ->> 'foo' ->> 0 AS Int32)",
        "  TableScan: test projection=[json_data]",
    ];

    assert_eq!(lines, expected);
}

#[tokio::test]
async fn test_arrow_nested_columns() {
    let sql = "select json_data->str_key1->str_key2 v from more_nested";
    let expected = [
        "+-------------+",
        "| v           |",
        "+-------------+",
        "| {array=[0]} |",
        "| {null=}     |",
        "| {null=}     |",
        "+-------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_arrow_nested_double_columns() {
    let sql = "select json_data->str_key1->str_key2->int_key v from more_nested";
    let expected = [
        "+---------+",
        "| v       |",
        "+---------+",
        "| {int=0} |",
        "| {null=} |",
        "| {null=} |",
        "+---------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_lexical_precedence_correct() {
    #[rustfmt::skip]
    let expected = [
        "+------+",
        "| v    |",
        "+------+",
        "| true |",
        "+------+",
    ];
    let sql = r#"select '{"a": "b"}'->>'a'='b' as v"#;
    let batches = run_query(sql).await.unwrap();
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_question_mark_contains() {
    let sql = "select name, json_data ? 'foo' from test";
    let expected = [
        "+------------------+-------------------+",
        "| name             | json_data ? 'foo' |",
        "+------------------+-------------------+",
        "| object_foo       | true              |",
        "| object_foo_array | true              |",
        "| object_foo_obj   | true              |",
        "| object_foo_null  | true              |",
        "| object_bar       | false             |",
        "| list_foo         | false             |",
        "| invalid_json     | false             |",
        "+------------------+-------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_arrow_filter() {
    let sql = "select name from test where (json_data->>'foo') = 'abc'";

    let expected = [
        "+------------+",
        "| name       |",
        "+------------+",
        "| object_foo |",
        "+------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_question_filter() {
    let sql = "select name from test where json_data ? 'foo'";
    let expected = [
        "+------------------+",
        "| name             |",
        "+------------------+",
        "| object_foo       |",
        "| object_foo_array |",
        "| object_foo_obj   |",
        "| object_foo_null  |",
        "+------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_json_get_union_is_null() {
    let sql = "select name, json_get(json_data, 'foo') is null from test";

    let expected = [
        "+------------------+----------------------------------------------+",
        "| name             | json_get(test.json_data,Utf8(\"foo\")) IS NULL |",
        "+------------------+----------------------------------------------+",
        "| object_foo       | false                                        |",
        "| object_foo_array | false                                        |",
        "| object_foo_obj   | false                                        |",
        "| object_foo_null  | true                                         |",
        "| object_bar       | true                                         |",
        "| list_foo         | true                                         |",
        "| invalid_json     | true                                         |",
        "+------------------+----------------------------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_json_get_union_is_not_null() {
    let sql = "select name, json_get(json_data, 'foo') is not null from test";

    let expected = [
        "+------------------+--------------------------------------------------+",
        "| name             | json_get(test.json_data,Utf8(\"foo\")) IS NOT NULL |",
        "+------------------+--------------------------------------------------+",
        "| object_foo       | true                                             |",
        "| object_foo_array | true                                             |",
        "| object_foo_obj   | true                                             |",
        "| object_foo_null  | false                                            |",
        "| object_bar       | false                                            |",
        "| list_foo         | false                                            |",
        "| invalid_json     | false                                            |",
        "+------------------+--------------------------------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_arrow_union_is_null() {
    let sql = "select name, (json_data->'foo') is null from test";
    let expected = [
        "+------------------+----------------------------+",
        "| name             | json_data -> 'foo' IS NULL |",
        "+------------------+----------------------------+",
        "| object_foo       | false                      |",
        "| object_foo_array | false                      |",
        "| object_foo_obj   | false                      |",
        "| object_foo_null  | true                       |",
        "| object_bar       | true                       |",
        "| list_foo         | true                       |",
        "| invalid_json     | true                       |",
        "+------------------+----------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_arrow_union_is_not_null() {
    let sql = "select name, (json_data->'foo') is not null from test";
    let expected = [
        "+------------------+--------------------------------+",
        "| name             | json_data -> 'foo' IS NOT NULL |",
        "+------------------+--------------------------------+",
        "| object_foo       | true                           |",
        "| object_foo_array | true                           |",
        "| object_foo_obj   | true                           |",
        "| object_foo_null  | false                          |",
        "| object_bar       | false                          |",
        "| list_foo         | false                          |",
        "| invalid_json     | false                          |",
        "+------------------+--------------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_arrow_scalar_union_is_null() {
    let sql = r#"
        select ('{"x": 1}'->'foo') is null as not_contains,
               ('{"foo": 1}'->'foo') is null as contains_num,
               ('{"foo": null}'->'foo') is null as contains_null"#;

    let expected = [
        "+--------------+--------------+---------------+",
        "| not_contains | contains_num | contains_null |",
        "+--------------+--------------+---------------+",
        "| true         | false        | true          |",
        "+--------------+--------------+---------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_long_arrow_cast() {
    let sql = "select (json_data->>'foo')::int from other";

    let expected = [
        "+---------------------+",
        "| json_data ->> 'foo' |",
        "+---------------------+",
        "| 42                  |",
        "| 42                  |",
        "|                     |",
        "|                     |",
        "+---------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_arrow_cast_numeric() {
    let sql = r#"select ('{"foo": 420}'->'foo')::numeric = 420"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));
}

#[tokio::test]
async fn test_dict_haystack() {
    let sql = "select json_get(json_data, 'foo') v from dicts";
    let expected = [
        "+-----------------------+",
        "| v                     |",
        "+-----------------------+",
        "| {object={\"bar\": [0]}} |",
        "|                       |",
        "|                       |",
        "|                       |",
        "+-----------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

fn check_for_null_dictionary_values(array: &dyn Array) {
    let array = array.as_any().downcast_ref::<DictionaryArray<Int64Type>>().unwrap();
    let keys_array = array.keys();
    let keys = keys_array
        .iter()
        .filter_map(|x| x.map(|v| usize::try_from(v).unwrap()))
        .collect::<Vec<_>>();
    let values_array = array.values();
    // no non-null keys should point to a null value
    for i in 0..values_array.len() {
        if values_array.is_null(i) {
            // keys should not contain
            if keys.contains(&i) {
                #[allow(clippy::print_stdout)]
                {
                    println!("keys: {keys:?}");
                    println!("values: {values_array:?}");
                    panic!("keys should not contain null values");
                }
            }
        }
    }
}

/// Test that we don't output nulls in dictionary values.
#[allow(clippy::doc_markdown)]
/// This can cause issues with arrow-rs and DataFusion; they expect nulls to be in keys.
#[tokio::test]
async fn test_dict_get_no_null_values() {
    let ctx = build_dict_schema().await;

    let sql = "select json_get(x, 'baz') v from data";
    let expected = [
        "+------------+",
        "| v          |",
        "+------------+",
        "|            |",
        "| {str=fizz} |",
        "|            |",
        "| {str=abcd} |",
        "|            |",
        "| {str=fizz} |",
        "| {str=fizz} |",
        "| {str=fizz} |",
        "| {str=fizz} |",
        "|            |",
        "+------------+",
    ];
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    assert_batches_eq!(expected, &batches);
    for batch in batches {
        check_for_null_dictionary_values(batch.column(0).as_ref());
    }

    let sql = "select json_get_str(x, 'baz') v from data";
    let expected = [
        "+------+", "| v    |", "+------+", "|      |", "| fizz |", "|      |", "| abcd |", "|      |", "| fizz |",
        "| fizz |", "| fizz |", "| fizz |", "|      |", "+------+",
    ];
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    assert_batches_eq!(expected, &batches);
    for batch in batches {
        check_for_null_dictionary_values(batch.column(0).as_ref());
    }
}

/// As above, for a column path, which goes through `invoke_array_array`.
#[tokio::test]
async fn test_dict_column_path_no_null_values() {
    let sql = "select json_as_text(json_data, str_key2) v from dicts";
    #[rustfmt::skip]
    let expected = [
        "+---+",
        "| v |",
        "+---+",
        "|   |",
        "|   |",
        "| 1 |",
        "| 2 |",
        "+---+",
    ];
    let batches = run_query(sql).await.unwrap();
    assert_batches_eq!(expected, &batches);
    for batch in batches {
        check_for_null_dictionary_values(batch.column(0).as_ref());
    }
}

/// A dictionary JSON column of every string value type, with a column path. The result is a
/// dictionary of the same string type.
#[tokio::test]
async fn test_dict_value_types_column_path() {
    for value_type in ["Utf8", "LargeUtf8", "Utf8View"] {
        let sql = format!(
            "select json_as_text(arrow_cast(json_data, 'Dictionary(Int32, {value_type})'), str_key) v from other"
        );
        let batches = run_query(&sql).await.unwrap();
        assert_eq!(
            display_rows(&batches),
            (
                DataType::Dictionary(Box::new(DataType::Int64), Box::new(value_type.parse().unwrap())),
                vec!["42".to_string(), String::new(), String::new(), String::new()]
            ),
            "{sql}"
        );
        for batch in &batches {
            check_for_null_dictionary_values(batch.column(0).as_ref());
        }
    }
}

/// The string functions return the string type of their JSON argument, and a dictionary of it for
/// a dictionary argument. A value is never longer than the JSON it comes from, so the result never
/// needs larger offsets than the argument.
#[tokio::test]
async fn test_string_result_follows_json_type() {
    let doc = r#"'{"s": "x\ny", "o": {"a": 1}}'"#;
    let dict = |value| DataType::Dictionary(Box::new(DataType::Int64), Box::new(value));
    for (json_type, want_type) in [
        ("Utf8", DataType::Utf8),
        ("LargeUtf8", DataType::LargeUtf8),
        ("Utf8View", DataType::Utf8View),
        ("Dictionary(Int32, Utf8View)", dict(DataType::Utf8View)),
    ] {
        let json = format!("arrow_cast(j, '{json_type}')");
        for (expr, want) in [
            (format!("json_as_text({json}, 's')"), "x\ny"),
            (format!("{json} ->> 'o'"), r#"{"a": 1}"#),
            (format!("json_get_str({json}, 's')"), "x\ny"),
            (format!("json_get_json({json}, 'o')"), r#"{"a": 1}"#),
        ] {
            let sql = format!("select {expr} from (values ({doc})) t(j)");
            let batches = run_query(&sql).await.unwrap();
            assert_eq!(
                display_rows(&batches),
                (want_type.clone(), vec![want.to_string()]),
                "{sql}"
            );
        }
    }
}

/// With `varchar` planned as `Utf8`, `json_get(..)::varchar` folds to `json_as_text` and drops the
/// cast, since `json_as_text` returns `Utf8` too. For a dictionary JSON argument it returns
/// `Dictionary(Int64, Utf8)`, so there the cast has to stay.
#[tokio::test]
async fn test_cast_json_get_dict_to_utf8() {
    let config = datafusion::prelude::SessionConfig::new()
        .set_str("datafusion.sql_parser.dialect", "postgres")
        .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false);
    let mut ctx = SessionContext::new_with_config(config);
    datafusion_functions_json::register_all(&mut ctx).unwrap();

    let doc = r#"'{"c": "y"}'"#;
    for json in [
        doc.to_string(),
        format!("arrow_cast({doc}, 'Dictionary(Int32, Utf8)')"),
        format!("arrow_cast(unnest([{doc}]), 'Dictionary(Int32, Utf8)')"),
    ] {
        let sql = format!("select cast(json_get({json}, 'c') as varchar)");
        let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        assert_eq!(display_val(batches).await, (DataType::Utf8, "y".to_string()), "{sql}");
    }
}

/// A string cast of `json_get` reads any JSON value as text, as `->>` does: a string without its
/// quotes, any other value as its JSON text, and a JSON null or a missing key as NULL.
#[tokio::test]
async fn test_cast_json_get_to_text() {
    let docs = [
        (r#"{"k": 1}"#, "1"),
        (r#"{"k": -2.5e3}"#, "-2.5e3"),
        (r#"{"k": true}"#, "true"),
        (r#"{"k": "x\ny"}"#, "x\ny"),
        (r#"{"k": null}"#, ""),
        (r#"{"k": {"a": [1, "b"]}}"#, r#"{"a": [1, "b"]}"#),
        (r#"{"k": [1, "x"]}"#, r#"[1, "x"]"#),
        (r#"{"other": 1}"#, ""),
    ];
    let values = docs
        .iter()
        .map(|(doc, _)| format!("('{doc}')"))
        .collect::<Vec<_>>()
        .join(", ");
    let want = docs.iter().map(|(_, text)| (*text).to_string()).collect::<Vec<_>>();

    for json_type in ["Utf8", "LargeUtf8", "Utf8View", "Dictionary(Int32, Utf8)"] {
        let json = format!("arrow_cast(j, '{json_type}')");
        for expr in [
            format!("({json} -> 'k')::text"),
            format!("({json} -> 'k')::varchar"),
            format!("cast(json_get({json}, 'k') as string)"),
        ] {
            let sql = format!("select {expr} from (values {values}) t(j)");
            let batches = run_query(&sql).await.unwrap();
            assert_eq!(display_rows(&batches), (DataType::Utf8View, want.clone()), "{sql}");
        }
    }

    // `json_data` is `Utf8View`, the type `::text` asks for, so the cast goes
    let plan = logical_plan(r"explain select (json_data -> 'foo')::text from test").await;
    assert!(
        plan[0].contains("Projection: json_as_text(test.json_data, Utf8(\"foo\")) AS"),
        "{plan:?}"
    );
}

/// A nested path is flattened into one call, and the string cast still folds to `json_as_text`.
#[tokio::test]
async fn test_cast_json_get_nested_to_text() {
    let sql =
        r#"select (j -> 'a' -> 'b')::text from (values ('{"a": {"b": 2}}'), ('{"a": {"b": [3]}}'), ('{"a": 4}')) t(j)"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(
        display_rows(&batches),
        (
            DataType::Utf8View,
            vec!["2".to_string(), "[3]".to_string(), String::new()]
        )
    );

    let plan = logical_plan(r"explain select (json_data -> 'foo' -> 'bar')::text from test").await;
    assert!(
        plan[0].contains("Projection: json_as_text(test.json_data, Utf8(\"foo\"), Utf8(\"bar\")) AS"),
        "{plan:?}"
    );
}

/// Every string cast target folds to `json_as_text`, and the result has the type that was asked
/// for. Here `json_as_text` returns `Utf8`, or `Dictionary(Int64, Utf8)` for the dictionary JSON
/// argument, so only `Utf8` over a plain string drops the cast.
#[tokio::test]
async fn test_cast_json_get_to_every_string_type() {
    use datafusion::logical_expr::{cast as cast_expr, col, lit};
    use datafusion_functions_json::udfs::json_get_udf;

    let ctx = create_context().await.unwrap();
    let docs = StringArray::from(vec![r#"{"k": 42}"#, r#"{"k": "x"}"#, r#"{"k": [1]}"#, r#"{"k": null}"#]);
    let want = vec!["42".to_string(), "x".to_string(), "[1]".to_string(), String::new()];
    let dict_type = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let dict_docs = cast(&docs, &dict_type).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("j", DataType::Utf8, false),
        Field::new("d", dict_type, false),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(docs), dict_docs]).unwrap();

    for target in [DataType::Utf8, DataType::Utf8View, DataType::LargeUtf8] {
        for column in ["j", "d"] {
            let expr = cast_expr(json_get_udf().call(vec![col(column), lit("k")]), target.clone()).alias("v");
            let df = ctx.read_batch(batch.clone()).unwrap().select(vec![expr]).unwrap();

            let plan = df.clone().into_optimized_plan().unwrap().display_indent().to_string();
            assert!(plan.contains("json_as_text("), "{target} {column}\n{plan}");
            assert!(!plan.contains("json_get("), "{target} {column}\n{plan}");
            let keeps_cast = plan.contains("CAST(json_as_text(");
            assert_eq!(
                keeps_cast,
                !(target == DataType::Utf8 && column == "j"),
                "{target} {column}\n{plan}"
            );

            let batches = df.collect().await.unwrap();
            assert_eq!(
                display_rows(&batches),
                (target.clone(), want.clone()),
                "{target} {column}"
            );
        }
    }
}

#[tokio::test]
async fn test_dict_haystack_filter() {
    let sql = "select json_data v from dicts where json_get(json_data, 'foo') is not null";
    let expected = [
        "+-------------------------+",
        "| v                       |",
        "+-------------------------+",
        "|  {\"foo\": {\"bar\": [0]}}  |",
        "+-------------------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_dict_haystack_needle() {
    let sql = "select json_get(json_get(json_data, str_key1), str_key2) v from dicts";
    let expected = [
        "+-------------+",
        "| v           |",
        "+-------------+",
        "| {array=[0]} |",
        "|             |",
        "|             |",
        "|             |",
        "+-------------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_dict_length() {
    let sql = "select json_length(json_data) v from dicts";
    #[rustfmt::skip]
    let expected = [
        "+---+",
        "| v |",
        "+---+",
        "| 1 |",
        "| 1 |",
        "| 2 |",
        "| 2 |",
        "+---+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_dict_contains() {
    let sql = "select json_contains(json_data, str_key2) v from dicts";
    let expected = [
        "+-------+",
        "| v     |",
        "+-------+",
        "| false |",
        "| false |",
        "| true  |",
        "| true  |",
        "+-------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_dict_contains_where() {
    let sql = "select str_key2 from dicts where json_contains(json_data, str_key2)";
    let expected = [
        "+----------+",
        "| str_key2 |",
        "+----------+",
        "| spam     |",
        "| snap     |",
        "+----------+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_dict_get_int() {
    let sql = "select json_get_int(json_data, str_key2) v from dicts";
    #[rustfmt::skip]
    let expected = [
        "+---+",
        "| v |",
        "+---+",
        "|   |",
        "|   |",
        "| 1 |",
        "| 2 |",
        "+---+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_dict_get_array() {
    // both calls take a column path, so both go through `invoke_array_array` with a dictionary
    // JSON argument; `json_get_array` does not re-wrap its result, so the output is a plain list
    let sql = "select json_get_array(json_get_json(json_data, str_key1), str_key2) v from dicts";
    #[rustfmt::skip]
    let expected = [
        "+-----+",
        "| v   |",
        "+-----+",
        "| [0] |",
        "|     |",
        "|     |",
        "|     |",
        "+-----+",
    ];

    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        let value_type = batches[0].schema().field(0).data_type().clone();
        assert!(
            matches!(value_type, DataType::List(_)),
            "unexpected type {value_type} for {dt}"
        );
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

/// Table `t` with a `Dictionary(key_type, Utf8View)` JSON column `j`, and path columns: `k` a
/// `Utf8` key, `kv` the same key as a `Dictionary(UInt8, Utf8View)`, `i` an `Int64` index and
/// `id` the same index as a `Dictionary(UInt8, Int64)`.
async fn build_dict_view_schema(key_type: &DataType) -> SessionContext {
    let docs = StringViewArray::from(vec![
        r#"{"a": "x", "b": 1, "c": [1, 2], "d": {"e": null}}"#,
        r#"[true, 2.5, "y"]"#,
        "not json",
    ]);
    // rows share documents and the last is null, so the keys are not just `0..len`
    let doc_keys = Int32Array::from(vec![
        Some(0),
        Some(0),
        Some(0),
        Some(0),
        Some(1),
        Some(1),
        Some(2),
        None,
    ]);
    let json = DictionaryArray::<Int32Type>::new(doc_keys, Arc::new(docs));
    let json = cast(
        &json,
        &DataType::Dictionary(Box::new(key_type.clone()), Box::new(DataType::Utf8View)),
    )
    .unwrap();

    let str_keys = ["a", "b", "c", "d", "a", "a", "a", "a"];
    let view_keys = DictionaryArray::<UInt8Type>::new(
        UInt8Array::from(vec![0, 1, 2, 3, 0, 0, 0, 0]),
        Arc::new(StringViewArray::from(vec!["a", "b", "c", "d"])),
    );
    let int_keys = Int64Array::from(vec![0, 0, 0, 0, 0, 1, 0, 0]);
    let dict_int_keys = DictionaryArray::<UInt8Type>::new(
        UInt8Array::from(vec![0, 0, 0, 0, 0, 1, 0, 0]),
        Arc::new(Int64Array::from(vec![0, 1])),
    );

    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("j", json.data_type().clone(), true),
            Field::new("k", DataType::Utf8, false),
            Field::new("kv", view_keys.data_type().clone(), false),
            Field::new("i", DataType::Int64, false),
            Field::new("id", dict_int_keys.data_type().clone(), false),
        ])),
        vec![
            json,
            Arc::new(StringArray::from(str_keys.to_vec())),
            Arc::new(view_keys),
            Arc::new(int_keys),
            Arc::new(dict_int_keys),
        ],
    )
    .unwrap();

    let ctx = create_context().await.unwrap();
    ctx.register_batch("t", batch).unwrap();
    ctx
}

/// A column path takes `invoke_array_array`, which has a branch per dictionary value type,
/// where a literal path takes `invoke_array_scalars`; this covers `Utf8View` values across key
/// types and path column encodings, and checks which functions keep the dictionary encoding.
#[tokio::test]
async fn test_dict_view_json_column_path() {
    let keyed = "select json_get(j, k) get, json_get_str(j, k) str, json_get_int(j, kv) int, \
        json_get_json(j, kv) json, json_as_text(j, k) text, json_contains(j, kv) contains from t";
    let keyed_expected = [
        "+----------------------+-----+-----+-------------+-------------+----------+",
        "| get                  | str | int | json        | text        | contains |",
        "+----------------------+-----+-----+-------------+-------------+----------+",
        "| {str=x}              | x   |     | \"x\"         | x           | true     |",
        "| {int=1}              |     | 1   | 1           | 1           | true     |",
        "| {array=[1, 2]}       |     |     | [1, 2]      | [1, 2]      | true     |",
        "| {object={\"e\": null}} |     |     | {\"e\": null} | {\"e\": null} | true     |",
        "|                      |     |     |             |             | false    |",
        "|                      |     |     |             |             | false    |",
        "|                      |     |     |             |             | false    |",
        "|                      |     |     |             |             | false    |",
        "+----------------------+-----+-----+-------------+-------------+----------+",
    ];
    let containers = "select json_get_array(j, k) arr, json_length(j, kv) len, json_object_keys(j, k) keys, \
        json_get_bool(j, i) bool, json_get_float(j, id) float, json_as_text(j, id) text_i from t";
    let containers_expected = [
        "+--------+-----+------+------+-------+--------+",
        "| arr    | len | keys | bool | float | text_i |",
        "+--------+-----+------+------+-------+--------+",
        "|        |     |      |      |       |        |",
        "|        |     |      |      |       |        |",
        "| [1, 2] | 2   |      |      |       |        |",
        "|        | 1   | [e]  |      |       |        |",
        "|        |     |      | true |       | true   |",
        "|        |     |      |      | 2.5   | 2.5    |",
        "|        |     |      |      |       |        |",
        "|        |     |      |      |       |        |",
        "+--------+-----+------+------+-------+--------+",
    ];
    // the functions whose `InvokeResult` sets `ACCEPT_DICT_RETURN`
    let dict_columns = ["get", "str", "json", "text", "keys", "text_i"];

    for key_type in [DataType::Int8, DataType::UInt16, DataType::Int32, DataType::UInt64] {
        let ctx = build_dict_view_schema(&key_type).await;
        for (sql, expected) in [(keyed, &keyed_expected), (containers, &containers_expected)] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            assert_batches_eq!(expected, &batches);
            for (field, column) in batches[0].schema().fields().iter().zip(batches[0].columns()) {
                let is_dict = matches!(field.data_type(), DataType::Dictionary(key, _) if **key == DataType::Int64);
                assert_eq!(
                    is_dict,
                    dict_columns.contains(&field.name().as_str()),
                    "unexpected type {} for {} with {key_type} keys",
                    field.data_type(),
                    field.name(),
                );
                if is_dict {
                    check_for_null_dictionary_values(column.as_ref());
                }
            }
        }
    }
}

/// A dictionary-encoded literal path is a `ScalarValue::Dictionary`, which `scalar_path` has to
/// unwrap for an integer index just as for a string key.
#[tokio::test]
async fn test_dict_scalar_path() {
    let cases = [
        (r#"'{"a": 20}'"#, "arrow_cast('a', 'Dictionary(Int32, Utf8View)')"),
        ("'[10, 20]'", "arrow_cast(1, 'Dictionary(Int32, Int64)')"),
        ("'[10, 20]'", "arrow_cast(1, 'Dictionary(Int32, UInt64)')"),
    ];
    for (doc, path) in cases {
        // a literal document is const-evaluated, a column is not
        for sql in [
            format!("select json_get_int({doc}, {path})"),
            format!("select json_get_int(j, {path}) from (select unnest([{doc}]) as j)"),
        ] {
            let batches = run_query(&sql).await.unwrap();
            assert_eq!(display_val(batches).await, (DataType::Int64, "20".to_string()), "{sql}");
        }
    }
}

/// An index of any integer type works as a path, whether a literal, a column, a dictionary or the
/// elements of a list path.
#[tokio::test]
async fn test_narrow_int_path() {
    for int_type in ["Int8", "Int16", "Int32", "UInt8", "UInt16", "UInt32"] {
        let index = format!("arrow_cast(1, '{int_type}')");
        let dict_index = format!("arrow_cast(1, 'Dictionary(Int32, {int_type})')");
        let mut queries = vec![
            format!("select json_get_int('[10, 20]', [{index}])"),
            format!("select json_get_int(j, [{index}]) from (select unnest(['[10, 20]']) as j)"),
        ];
        for path in [&index, &dict_index] {
            queries.extend([
                format!("select json_get_int('[10, 20]', {path})"),
                format!("select json_get_int(j, {path}) from (select unnest(['[10, 20]']) as j)"),
                format!("select json_get_int('[10, 20]', p) from (select {path} as p)"),
                format!("select json_get_int(j, p) from (select unnest(['[10, 20]']) as j, {path} as p)"),
            ]);
        }
        for sql in queries {
            let batches = run_query(&sql).await.unwrap();
            assert_eq!(display_val(batches).await, (DataType::Int64, "20".to_string()), "{sql}");
        }
    }
}

#[tokio::test]
async fn test_narrow_int_path_column() {
    let sql = "select json_get_int(j, p) as v from (select unnest(['[10, 20]', '[30, 40]', '[50]']) as j, \
               arrow_cast(unnest([1, 0, -1]), 'Int8') as p)";
    let batches = run_query(sql).await.unwrap();
    let expected = ["+----+", "| v  |", "+----+", "| 20 |", "| 30 |", "| 50 |", "+----+"];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_narrow_int_path_operator() {
    let sql = "select ('[5, 2]'->(arrow_cast(1, 'UInt32')))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=2}");
}

async fn build_dict_schema() -> SessionContext {
    let mut builder = StringDictionaryBuilder::<Int8Type>::new();
    builder.append(r#"{"foo": "bar"}"#).unwrap();
    builder.append(r#"{"baz": "fizz"}"#).unwrap();
    builder.append("nah").unwrap();
    builder.append(r#"{"baz": "abcd"}"#).unwrap();
    builder.append_null();
    builder.append(r#"{"baz": "fizz"}"#).unwrap();
    builder.append(r#"{"baz": "fizz"}"#).unwrap();
    builder.append(r#"{"baz": "fizz"}"#).unwrap();
    builder.append(r#"{"baz": "fizz"}"#).unwrap();
    builder.append_null();

    let dict = builder.finish();

    assert_eq!(dict.len(), 10);
    assert_eq!(dict.values().len(), 4);

    let array = Arc::new(dict) as ArrayRef;

    let schema = Arc::new(Schema::new(vec![Field::new(
        "x",
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
        true,
    )]));

    let data = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();

    let ctx = create_context().await.unwrap();
    ctx.register_batch("data", data).unwrap();
    ctx
}

#[tokio::test]
async fn test_dict_filter() {
    let ctx = build_dict_schema().await;

    let sql = "select json_get(x, 'baz') v from data";
    let expected = [
        "+------------+",
        "| v          |",
        "+------------+",
        "|            |",
        "| {str=fizz} |",
        "|            |",
        "| {str=abcd} |",
        "|            |",
        "| {str=fizz} |",
        "| {str=fizz} |",
        "| {str=fizz} |",
        "| {str=fizz} |",
        "|            |",
        "+------------+",
    ];

    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();

    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_dict_filter_is_not_null() {
    let ctx = build_dict_schema().await;
    let sql = "select x from data where json_get(x, 'baz') is not null";
    let expected = [
        "+-----------------+",
        "| x               |",
        "+-----------------+",
        "| {\"baz\": \"fizz\"} |",
        "| {\"baz\": \"abcd\"} |",
        "| {\"baz\": \"fizz\"} |",
        "| {\"baz\": \"fizz\"} |",
        "| {\"baz\": \"fizz\"} |",
        "| {\"baz\": \"fizz\"} |",
        "+-----------------+",
    ];

    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();

    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_dict_filter_contains() {
    let ctx = build_dict_schema().await;
    let sql = "select x from data where json_contains(x, 'baz')";
    let expected = [
        "+-----------------+",
        "| x               |",
        "+-----------------+",
        "| {\"baz\": \"fizz\"} |",
        "| {\"baz\": \"abcd\"} |",
        "| {\"baz\": \"fizz\"} |",
        "| {\"baz\": \"fizz\"} |",
        "| {\"baz\": \"fizz\"} |",
        "| {\"baz\": \"fizz\"} |",
        "+-----------------+",
    ];

    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();

    assert_batches_eq!(expected, &batches);

    // test with a boolean OR as well
    let batches = ctx
        .sql(&format!("{sql} or false"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_object_keys() {
    let expected = [
        "+----------------------------------+",
        "| json_object_keys(test.json_data) |",
        "+----------------------------------+",
        "| [foo]                            |",
        "| [foo]                            |",
        "| [foo]                            |",
        "| [foo]                            |",
        "| [bar]                            |",
        "|                                  |",
        "|                                  |",
        "+----------------------------------+",
    ];

    let sql = "select json_object_keys(json_data) from test";
    for_all_json_datatypes(async |dt| {
        let batches = run_query_datatype(sql, dt).await.unwrap();
        assert_batches_eq!(expected, &batches);
    })
    .await;
}

#[tokio::test]
async fn test_json_object_keys_many() {
    let expected = [
        "+-----------------------+",
        "| v                     |",
        "+-----------------------+",
        "| [foo, bar, spam, ham] |",
        "+-----------------------+",
    ];

    let sql = r#"select json_object_keys('{"foo": 1, "bar": 2.2, "spam": true, "ham": []}') as v"#;
    let batches = run_query(sql).await.unwrap();
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_object_keys_nested() {
    let json = r#"'{"foo": [{"bar": {"spam": true, "ham": []}}]}'"#;

    let sql = format!("select json_object_keys({json}) as v");
    let batches = run_query(&sql).await.unwrap();
    #[rustfmt::skip]
    let expected = [
        "+-------+",
        "| v     |",
        "+-------+",
        "| [foo] |",
        "+-------+",
    ];
    assert_batches_eq!(expected, &batches);

    let sql = format!("select json_object_keys({json}, 'foo') as v");
    let batches = run_query(&sql).await.unwrap();
    #[rustfmt::skip]
    let expected = [
        "+---+",
        "| v |",
        "+---+",
        "|   |",
        "+---+",
    ];
    assert_batches_eq!(expected, &batches);

    let sql = format!("select json_object_keys({json}, 'foo', 0) as v");
    let batches = run_query(&sql).await.unwrap();
    #[rustfmt::skip]
    let expected = [
        "+-------+",
        "| v     |",
        "+-------+",
        "| [bar] |",
        "+-------+",
    ];
    assert_batches_eq!(expected, &batches);

    let sql = format!("select json_object_keys({json}, 'foo', 0, 'bar') as v");
    let batches = run_query(&sql).await.unwrap();
    #[rustfmt::skip]
    let expected = [
        "+-------------+",
        "| v           |",
        "+-------------+",
        "| [spam, ham] |",
        "+-------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_lookup_literal_column_matrix() {
    let sql = r#"
WITH json_columns AS (
    SELECT unnest(['{"a": 1}', '{"b": 2}']) as json_column
), attr_names AS (
    -- this is deliberately a different length to json_columns
    SELECT
        unnest(['a', 'b', 'c']) as attr_name,
        arrow_cast(unnest(['a', 'b', 'c']), 'Dictionary(Int32, Utf8)') as attr_name_dict
)
SELECT
    attr_name,
    json_column,
    'a' = attr_name,
    json_get('{"a": 1}', attr_name),       -- literal lookup with column
    json_get('{"a": 1}', attr_name_dict),  -- literal lookup with dict column
    json_get('{"a": 1}', 'a'),             -- literal lookup with literal
    json_get(json_column, attr_name),      -- column lookup with column
    json_get(json_column, attr_name_dict), -- column lookup with dict column
    json_get(json_column, 'a')             -- column lookup with literal
FROM json_columns, attr_names
"#;

    let expected = [
        "+-----------+-------------+----------------------------------+-------------------------------------------------+------------------------------------------------------+--------------------------------------+---------------------------------------------------------+--------------------------------------------------------------+----------------------------------------------+",
        "| attr_name | json_column | Utf8(\"a\") = attr_names.attr_name | json_get(Utf8(\"{\"a\": 1}\"),attr_names.attr_name) | json_get(Utf8(\"{\"a\": 1}\"),attr_names.attr_name_dict) | json_get(Utf8(\"{\"a\": 1}\"),Utf8(\"a\")) | json_get(json_columns.json_column,attr_names.attr_name) | json_get(json_columns.json_column,attr_names.attr_name_dict) | json_get(json_columns.json_column,Utf8(\"a\")) |",
        "+-----------+-------------+----------------------------------+-------------------------------------------------+------------------------------------------------------+--------------------------------------+---------------------------------------------------------+--------------------------------------------------------------+----------------------------------------------+",
        "| a         | {\"a\": 1}    | true                             | {int=1}                                         | {int=1}                                              | {int=1}                              | {int=1}                                                 | {int=1}                                                      | {int=1}                                      |",
        "| b         | {\"a\": 1}    | false                            | {null=}                                         | {null=}                                              | {int=1}                              | {null=}                                                 | {null=}                                                      | {int=1}                                      |",
        "| c         | {\"a\": 1}    | false                            | {null=}                                         | {null=}                                              | {int=1}                              | {null=}                                                 | {null=}                                                      | {int=1}                                      |",
        "| a         | {\"b\": 2}    | true                             | {int=1}                                         | {int=1}                                              | {int=1}                              | {null=}                                                 | {null=}                                                      | {null=}                                      |",
        "| b         | {\"b\": 2}    | false                            | {null=}                                         | {null=}                                              | {int=1}                              | {int=2}                                                 | {int=2}                                                      | {null=}                                      |",
        "| c         | {\"b\": 2}    | false                            | {null=}                                         | {null=}                                              | {int=1}                              | {null=}                                                 | {null=}                                                      | {null=}                                      |",
        "+-----------+-------------+----------------------------------+-------------------------------------------------+------------------------------------------------------+--------------------------------------+---------------------------------------------------------+--------------------------------------------------------------+----------------------------------------------+",
    ];

    let batches = run_query(sql).await.unwrap();
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_lookup_literal_column_matrix_dictionaries() {
    let sql = r#"
WITH json_columns AS (
    SELECT arrow_cast(unnest(['{"a": 1}', '{"b": 2}']), 'Dictionary(Int32, Utf8)') as json_column
), attr_names AS (
    -- this is deliberately a different length to json_columns
    SELECT
        unnest(['a', 'b', 'c']) as attr_name,
        arrow_cast(unnest(['a', 'b', 'c']), 'Dictionary(Int32, Utf8)') as attr_name_dict
)
SELECT
    attr_name,
    json_column,
    'a' = attr_name,
    json_get('{"a": 1}', attr_name),       -- literal lookup with column
    json_get('{"a": 1}', attr_name_dict),  -- literal lookup with dict column
    json_get('{"a": 1}', 'a'),             -- literal lookup with literal
    json_get(json_column, attr_name),      -- column lookup with column
    json_get(json_column, attr_name_dict), -- column lookup with dict column
    json_get(json_column, 'a')             -- column lookup with literal
FROM json_columns, attr_names
"#;

    // NB as compared to the non-dictionary case, we null out the dictionary keys if the return
    // value is a dict, which is why we get true nulls instead of {null=}
    let expected = [
        "+-----------+-------------+----------------------------------+-------------------------------------------------+------------------------------------------------------+--------------------------------------+---------------------------------------------------------+--------------------------------------------------------------+----------------------------------------------+",
        "| attr_name | json_column | Utf8(\"a\") = attr_names.attr_name | json_get(Utf8(\"{\"a\": 1}\"),attr_names.attr_name) | json_get(Utf8(\"{\"a\": 1}\"),attr_names.attr_name_dict) | json_get(Utf8(\"{\"a\": 1}\"),Utf8(\"a\")) | json_get(json_columns.json_column,attr_names.attr_name) | json_get(json_columns.json_column,attr_names.attr_name_dict) | json_get(json_columns.json_column,Utf8(\"a\")) |",
        "+-----------+-------------+----------------------------------+-------------------------------------------------+------------------------------------------------------+--------------------------------------+---------------------------------------------------------+--------------------------------------------------------------+----------------------------------------------+",
        "| a         | {\"a\": 1}    | true                             | {int=1}                                         | {int=1}                                              | {int=1}                              | {int=1}                                                 | {int=1}                                                      | {int=1}                                      |",
        "| b         | {\"a\": 1}    | false                            | {null=}                                         | {null=}                                              | {int=1}                              |                                                         |                                                              | {int=1}                                      |",
        "| c         | {\"a\": 1}    | false                            | {null=}                                         | {null=}                                              | {int=1}                              |                                                         |                                                              | {int=1}                                      |",
        "| a         | {\"b\": 2}    | true                             | {int=1}                                         | {int=1}                                              | {int=1}                              |                                                         |                                                              |                                              |",
        "| b         | {\"b\": 2}    | false                            | {null=}                                         | {null=}                                              | {int=1}                              | {int=2}                                                 | {int=2}                                                      |                                              |",
        "| c         | {\"b\": 2}    | false                            | {null=}                                         | {null=}                                              | {int=1}                              |                                                         |                                                              |                                              |",
        "+-----------+-------------+----------------------------------+-------------------------------------------------+------------------------------------------------------+--------------------------------------+---------------------------------------------------------+--------------------------------------------------------------+----------------------------------------------+",
    ];

    let batches = run_query(sql).await.unwrap();
    assert_batches_eq!(expected, &batches);
}

/// A dictionary-encoded JSON literal goes through the scalar paths of `invoke` — scalar/scalar
/// for a literal path, scalar/array for a column path. For the functions whose result keeps the
/// dictionary encoding of their input, those paths have to wrap their result just as the array
/// paths do, or it disagrees with the type `return_type` declared.
#[tokio::test]
async fn test_dict_scalar_json() {
    let doc = r#"'{"a": {"b": "x"}, "c": "y"}'"#;
    let dict_doc = format!("arrow_cast({doc}, 'Dictionary(Int32, Utf8)')");
    let cases = [
        ("json_get", "a", r#"{object={"b": "x"}}"#),
        ("json_get_str", "c", "y"),
        ("json_get_json", "a", r#"{"b": "x"}"#),
        ("json_as_text", "c", "y"),
        ("json_object_keys", "a", "[b]"),
    ];

    for (func, key, expected) in cases {
        // the same call on a plain literal gives the type the dictionary wraps
        let (value_type, _) = display_val(run_query(&format!("select {func}({doc}, '{key}')")).await.unwrap()).await;
        let dict_type = DataType::Dictionary(Box::new(DataType::Int64), Box::new(value_type));

        let sql = format!("select {func}({dict_doc}, '{key}')");
        let batches = run_query(&sql).await.unwrap();
        check_for_null_dictionary_values(batches[0].column(0).as_ref());
        assert_eq!(
            display_val(batches).await,
            (dict_type.clone(), expected.to_string()),
            "{sql}"
        );

        let sql = format!("select {func}({dict_doc}, 'missing')");
        let batches = run_query(&sql).await.unwrap();
        check_for_null_dictionary_values(batches[0].column(0).as_ref());
        assert_eq!(display_val(batches).await, (dict_type.clone(), String::new()), "{sql}");

        let sql = format!("select {func}({dict_doc}, k) from (select unnest(['{key}', 'missing']) as k)");
        let batches = run_query(&sql).await.unwrap();
        assert_eq!(
            display_rows(&batches),
            (dict_type, vec![expected.to_string(), String::new()]),
            "{sql}"
        );
        for batch in &batches {
            check_for_null_dictionary_values(batch.column(0).as_ref());
        }
    }
}

// ============================================================================
// json_from_scalar tests
// ============================================================================

#[tokio::test]
async fn test_json_from_scalar_int() {
    let sql = "select json_from_scalar(42)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=42}");
}

#[tokio::test]
async fn test_json_from_scalar_float() {
    let sql = "select json_from_scalar(3.14)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{float=3.14}");
}

#[tokio::test]
async fn test_json_from_scalar_string() {
    let sql = "select json_from_scalar('hello')";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{str=hello}");
}

#[tokio::test]
async fn test_json_from_scalar_bool_true() {
    let sql = "select json_from_scalar(true)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{bool=true}");
}

#[tokio::test]
async fn test_json_from_scalar_bool_false() {
    let sql = "select json_from_scalar(false)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{bool=false}");
}

#[tokio::test]
async fn test_json_from_scalar_null() {
    let sql = "select json_from_scalar(NULL)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{null=}");
}

#[tokio::test]
async fn test_json_from_scalar_typed_null() {
    // Test that a typed NULL (e.g., NULL::int) still produces JsonNull
    let sql = "select json_from_scalar(NULL::int)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{null=}");
}

#[tokio::test]
async fn test_json_from_scalar_int_coercion() {
    // Test that smaller integer types are coerced to Int64
    let sql = "select json_from_scalar(arrow_cast(42, 'Int32'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=42}");
}

#[tokio::test]
async fn test_json_from_scalar_float32_coercion() {
    // Test that Float32 is coerced to Float64
    let sql = "select json_from_scalar(arrow_cast(3.14, 'Float32'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    // Float32 to Float64 conversion may have precision differences
    assert!(value_repr.starts_with("{float=3.14"));
}

#[tokio::test]
async fn test_json_from_scalar_alias() {
    // Test the scalar_to_json alias
    let sql = "select scalar_to_json(42)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=42}");
}

#[tokio::test]
async fn test_json_from_scalar_column() {
    // Test with a column of values
    let sql = r"
        WITH data AS (
            SELECT unnest([1, 2, 3]) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {int=1}                    |",
        "| {int=2}                    |",
        "| {int=3}                    |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_column_with_nulls() {
    // Test with a column that contains null values
    let sql = r"
        WITH data AS (
            SELECT unnest([1, NULL, 3]) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {int=1}                    |",
        "| {null=}                    |",
        "| {int=3}                    |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_string_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(['foo', 'bar', 'baz']) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {str=foo}                  |",
        "| {str=bar}                  |",
        "| {str=baz}                  |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_bool_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest([true, false, true]) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {bool=true}                |",
        "| {bool=false}               |",
        "| {bool=true}                |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_uint64_overflow() {
    // UInt64 value larger than i64::MAX should error
    let sql = "select json_from_scalar(arrow_cast(18446744073709551615, 'UInt64'))";
    let result = run_query(sql).await;
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("out of range"));
}

#[tokio::test]
async fn test_json_from_scalar_uint64_max_valid() {
    // i64::MAX as UInt64 should work
    let sql = "select json_from_scalar(arrow_cast(9223372036854775807, 'UInt64'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=9223372036854775807}");
}

#[tokio::test]
async fn test_json_from_scalar_negative_int() {
    let sql = "select json_from_scalar(-42)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=-42}");
}

#[tokio::test]
async fn test_json_from_scalar_int64_min() {
    // i64::MIN = -9223372036854775808
    let sql = "select json_from_scalar(-9223372036854775808)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=-9223372036854775808}");
}

#[tokio::test]
async fn test_json_from_scalar_int64_max() {
    // i64::MAX = 9223372036854775807
    let sql = "select json_from_scalar(9223372036854775807)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=9223372036854775807}");
}

#[tokio::test]
async fn test_json_from_scalar_int8() {
    let sql = "select json_from_scalar(arrow_cast(127, 'Int8'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=127}");
}

#[tokio::test]
async fn test_json_from_scalar_int8_negative() {
    let sql = "select json_from_scalar(arrow_cast(-128, 'Int8'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=-128}");
}

#[tokio::test]
async fn test_json_from_scalar_int16() {
    let sql = "select json_from_scalar(arrow_cast(32767, 'Int16'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=32767}");
}

#[tokio::test]
async fn test_json_from_scalar_uint8() {
    let sql = "select json_from_scalar(arrow_cast(255, 'UInt8'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=255}");
}

#[tokio::test]
async fn test_json_from_scalar_uint16() {
    let sql = "select json_from_scalar(arrow_cast(65535, 'UInt16'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=65535}");
}

#[tokio::test]
async fn test_json_from_scalar_uint32() {
    let sql = "select json_from_scalar(arrow_cast(4294967295, 'UInt32'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{int=4294967295}");
}

#[tokio::test]
async fn test_json_from_scalar_float_infinity() {
    // Positive infinity
    let sql = "select json_from_scalar(arrow_cast('Infinity', 'Float64'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{float=inf}");
}

#[tokio::test]
async fn test_json_from_scalar_float_neg_infinity() {
    // Negative infinity
    let sql = "select json_from_scalar(arrow_cast('-Infinity', 'Float64'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{float=-inf}");
}

#[tokio::test]
async fn test_json_from_scalar_float_nan() {
    // NaN
    let sql = "select json_from_scalar(arrow_cast('NaN', 'Float64'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{float=NaN}");
}

#[tokio::test]
async fn test_json_from_scalar_null_boolean() {
    let sql = "select json_from_scalar(NULL::boolean)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{null=}");
}

#[tokio::test]
async fn test_json_from_scalar_null_float() {
    let sql = "select json_from_scalar(NULL::float)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{null=}");
}

#[tokio::test]
async fn test_json_from_scalar_null_varchar() {
    let sql = "select json_from_scalar(NULL::varchar)";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{null=}");
}

#[tokio::test]
async fn test_json_from_scalar_empty_string() {
    let sql = "select json_from_scalar('')";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{str=}");
}

#[tokio::test]
async fn test_json_from_scalar_large_utf8() {
    let sql = "select json_from_scalar(arrow_cast('large string', 'LargeUtf8'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{str=large string}");
}

#[tokio::test]
async fn test_json_from_scalar_utf8_view() {
    let sql = "select json_from_scalar(arrow_cast('view string', 'Utf8View'))";
    let batches = run_query(sql).await.unwrap();
    let (value_type, value_repr) = display_val(batches).await;
    assert!(matches!(value_type, DataType::Union(_, _)));
    assert_eq!(value_repr, "{str=view string}");
}

#[tokio::test]
async fn test_json_from_scalar_unsupported_type() {
    // Date32 is not a supported type
    let sql = "select json_from_scalar(arrow_cast('2021-01-01', 'Date32'))";
    let result = run_query(sql).await;
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("Unsupported type"));
}

#[tokio::test]
async fn test_json_from_scalar_no_args() {
    let sql = "select json_from_scalar()";
    let result = run_query(sql).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_json_from_scalar_too_many_args() {
    let sql = "select json_from_scalar(1, 2)";
    let result = run_query(sql).await;
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("The function 'json_from_scalar' expected 1 arguments but received 2"),
        "Err: {err}"
    );
}

#[tokio::test]
async fn test_json_from_scalar_float_column_with_nulls() {
    let sql = r"
        WITH data AS (
            SELECT unnest([1.5, NULL, 3.5]) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {float=1.5}                |",
        "| {null=}                    |",
        "| {float=3.5}                |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_uint64_column_overflow() {
    // Array with a UInt64 value that overflows i64
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast([1, 18446744073709551615], 'List(UInt64)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let result = run_query(sql).await;
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("out of range"));
}

#[tokio::test]
async fn test_json_from_scalar_int8_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast([1, 2, 3], 'List(Int8)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {int=1}                    |",
        "| {int=2}                    |",
        "| {int=3}                    |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_int16_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast([1, 2, 3], 'List(Int16)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {int=1}                    |",
        "| {int=2}                    |",
        "| {int=3}                    |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_int32_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast([1, 2, 3], 'List(Int32)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {int=1}                    |",
        "| {int=2}                    |",
        "| {int=3}                    |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_uint8_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast([1, 2, 3], 'List(UInt8)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {int=1}                    |",
        "| {int=2}                    |",
        "| {int=3}                    |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_uint16_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast([1, 2, 3], 'List(UInt16)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {int=1}                    |",
        "| {int=2}                    |",
        "| {int=3}                    |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_uint32_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast([1, 2, 3], 'List(UInt32)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {int=1}                    |",
        "| {int=2}                    |",
        "| {int=3}                    |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_float32_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast([1.0, 2.0, 3.0], 'List(Float32)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {float=1.0}                |",
        "| {float=2.0}                |",
        "| {float=3.0}                |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_large_utf8_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast(['foo', 'bar', 'baz'], 'List(LargeUtf8)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {str=foo}                  |",
        "| {str=bar}                  |",
        "| {str=baz}                  |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_utf8_view_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast(['foo', 'bar', 'baz'], 'List(Utf8View)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {str=foo}                  |",
        "| {str=bar}                  |",
        "| {str=baz}                  |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_from_scalar_null_column() {
    let sql = r"
        WITH data AS (
            SELECT unnest(arrow_cast([NULL, NULL, NULL], 'List(Null)')) as val
        )
        SELECT json_from_scalar(val) FROM data
    ";
    let batches = run_query(sql).await.unwrap();
    let expected = [
        "+----------------------------+",
        "| json_from_scalar(data.val) |",
        "+----------------------------+",
        "| {null=}                    |",
        "| {null=}                    |",
        "| {null=}                    |",
        "+----------------------------+",
    ];
    assert_batches_eq!(expected, &batches);
}

#[tokio::test]
async fn test_json_union_to_text() {
    // Flatten the heterogeneous union from `json_get` to JSON text, exercising the
    // str / array (list member) / object / null arms in a single batch.
    let batches = run_query("select name, json_union_to_text(json_get(json_data, 'foo')) as foo from test")
        .await
        .unwrap();

    let expected = [
        "+------------------+-------+",
        "| name             | foo   |",
        "+------------------+-------+",
        "| object_foo       | \"abc\" |",
        "| object_foo_array | [1]   |",
        "| object_foo_obj   | {}    |",
        "| object_foo_null  |       |",
        "| object_bar       |       |",
        "| list_foo         |       |",
        "| invalid_json     |       |",
        "+------------------+-------+",
    ];
    assert_batches_eq!(expected, &batches);

    // The output column is tagged with the canonical Arrow JSON extension type.
    let field = batches[0].schema().field_with_name("foo").unwrap().clone();
    assert_eq!(field.data_type(), &DataType::Utf8View);
    assert_eq!(
        field.metadata().get("ARROW:extension:name").map(String::as_str),
        Some("arrow.json")
    );
    assert_eq!(field.metadata(), &json_field_metadata());
}

#[tokio::test]
async fn test_json_union_to_text_arms() {
    // array and object arms already hold raw JSON text and pass through verbatim,
    // including nested structures.
    let (dt, repr) = display_val(
        run_query(r#"select json_union_to_text(json_get('{"a": [1, {"b": 2}]}', 'a'))"#)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(dt, DataType::Utf8View);
    assert_eq!(repr, r#"[1, {"b": 2}]"#);

    // string scalars are JSON-quoted and escaped (here: embedded quote + newline)
    let (_, repr) = display_val(
        run_query(r#"select json_union_to_text(json_get('{"s": "a\"b\n"}', 's'))"#)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(repr, r#""a\"b\n""#);

    // numbers and booleans render as bare JSON literals
    let (_, repr) = display_val(
        run_query(r#"select json_union_to_text(json_get('{"n": 42}', 'n'))"#)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(repr, "42");
    let (_, repr) = display_val(
        run_query(r#"select json_union_to_text(json_get('{"b": true}', 'b'))"#)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(repr, "true");
}

// `#>` and `#>>`, the postgres JSON path operators.
//
// `a #> array['x', 'y']` is `a -> 'x' -> 'y'`, and `a #>> array['x', 'y']` is `a -> 'x' ->> 'y'`.

const NESTED: &str = r#"'{"a": {"b": {"c": "x"}}}'"#;

#[tokio::test]
async fn test_hash_long_arrow_path() {
    let batches = run_query(&format!("select {NESTED} #>> array['a', 'b', 'c']"))
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "x".to_string()));
}

#[tokio::test]
async fn test_hash_long_arrow_single_element() {
    let batches = run_query(&format!("select {NESTED} #>> array['a']")).await.unwrap();
    assert_eq!(
        display_val(batches).await,
        (DataType::Utf8, r#"{"b": {"c": "x"}}"#.to_string())
    );
}

#[tokio::test]
async fn test_hash_arrow_path() {
    // `#>` keeps the value as JSON, where `#>>` renders it as text
    let batches = run_query(&format!("select {NESTED} #> array['a', 'b']")).await.unwrap();
    assert_eq!(display_val(batches).await.1, r#"{object={"c": "x"}}"#);
}

#[tokio::test]
async fn test_hash_long_arrow_cast_array() {
    let sql = format!("select {NESTED} #>> array['a', 'b', 'c']::text[]");
    let batches = run_query(&sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "x".to_string()));
}

#[tokio::test]
async fn test_hash_long_arrow_missing_path() {
    // a missing path is null, never an error
    let batches = run_query(&format!("select {NESTED} #>> array['nope', 'nope']"))
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, String::new()));
}

#[tokio::test]
async fn test_hash_long_arrow_dotted_key() {
    // a key containing dots is a single element
    let sql = r#"select '{"code.file.path": "main.py"}' #>> array['code.file.path']"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "main.py".to_string()));
}

#[tokio::test]
async fn test_hash_arrow_equivalent_to_arrow_chain() {
    let sql = format!("select ({NESTED} #>> array['a', 'b', 'c']) = ({NESTED} -> 'a' -> 'b' ->> 'c')");
    let batches = run_query(&sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Boolean, "true".to_string()));
}

#[tokio::test]
async fn test_hash_long_arrow_integer_list() {
    // a list of integers is a path of indices; a list is homogeneous, so a mixed path spells
    // its indices as text and relies on the index-or-key rule instead
    let batches = run_query("select '[[1, 2], [3, 4]]' #>> array[1, 0]").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "3".to_string()));

    let batches = run_query("select '[[1, 2], [3, 4]]' #>> array[-1, -1]").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "4".to_string()));

    let sql = r#"select '{"a": [{"b": "x"}]}' #>> array['a', '0', 'b']"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "x".to_string()));
}

#[tokio::test]
async fn test_hash_long_arrow_null_element() {
    // a null path element is null overall, as in postgres
    let batches = run_query(&format!("select {NESTED} #>> array['a', null]"))
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, String::new()));
}

#[tokio::test]
async fn test_hash_long_arrow_param() {
    let params = || vec![ScalarValue::Utf8(Some("a".to_string()))];

    // with a cast to `text[]`...
    let sql = format!("select {NESTED} #>> array[$1]::text[]");
    let batches = run_query_params(&sql, &DataType::Utf8View, params()).await.unwrap();
    assert_eq!(
        display_val(batches).await,
        (DataType::Utf8, r#"{"b": {"c": "x"}}"#.to_string())
    );

    // ...and without it: the placeholder has no type until bound, and the list is accepted anyway
    let sql = format!("select {NESTED} #>> array[$1]");
    let batches = run_query_params(&sql, &DataType::Utf8View, params()).await.unwrap();
    assert_eq!(
        display_val(batches).await,
        (DataType::Utf8, r#"{"b": {"c": "x"}}"#.to_string())
    );

    // mixed placeholders and literals
    let sql = format!("select {NESTED} #>> array[$1, 'b', 'c']::text[]");
    let batches = run_query_params(&sql, &DataType::Utf8View, params()).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "x".to_string()));
}

#[tokio::test]
async fn test_hash_long_arrow_list_param() {
    // the whole path as one bound parameter
    let sql = format!("select {NESTED} #>> $1::text[]");
    let path = ScalarValue::List(ScalarValue::new_list_nullable(
        &[
            ScalarValue::Utf8(Some("a".to_string())),
            ScalarValue::Utf8(Some("b".to_string())),
        ],
        &DataType::Utf8,
    ));
    let batches = run_query_params(&sql, &DataType::Utf8View, vec![path]).await.unwrap();
    assert_eq!(
        display_val(batches).await,
        (DataType::Utf8, r#"{"c": "x"}"#.to_string())
    );
}

#[tokio::test]
async fn test_json_as_text_list_path() {
    // the list form is a property of the functions, not just the operators
    let sql = r#"select json_as_text('{"a": {"b": 1}}', array['a', 'b'])"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "1".to_string()));
}

#[tokio::test]
async fn test_hash_long_arrow_list_column() {
    // a list-valued column is one path per row, which is not supported
    let err = run_query("select json_data #>> array[name] from test")
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .starts_with("Execution error: unexpected second argument type, expected string or int array, got List"),
        "{err}"
    );
}

#[tokio::test]
async fn test_plan_hash_long_arrow() {
    // the path is passed through whole, and DataFusion folds a constant array into a list literal
    let lines = logical_plan(r"explain select json_data #>> array['a', 'b']::text[] from test").await;
    assert_eq!(
        lines,
        [
            "Projection: json_as_text(test.json_data, List([a, b])) AS json_data #>> make_array(Utf8(\"a\"), Utf8(\"b\"))",
            "  TableScan: test projection=[json_data]",
        ]
    );

    let lines = logical_plan(r"explain select json_data #> array['a', 'b'] from test").await;
    assert_eq!(
        lines,
        [
            "Projection: json_get(test.json_data, List([a, b])) AS json_data #> make_array(Utf8(\"a\"), Utf8(\"b\"))",
            "  TableScan: test projection=[json_data]",
        ]
    );
}

#[tokio::test]
async fn test_hash_long_arrow_index_or_key() {
    // as in postgres, a path element is resolved against the value it reaches: an index
    // for an array, a key for an object, even when the element spells an integer
    let sql = r#"select '{"items": [{"n": "first"}, {"n": "second"}]}' #>> array['items', '1', 'n']"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "second".to_string()));

    let sql = r#"select '{"0": "v"}' #>> array['0']"#;
    let batches = run_query(sql).await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "v".to_string()));

    // a non-integer element reaching an array is null, as is an out of range index
    let batches = run_query("select '[1, 2]' #>> array['x']").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, String::new()));

    let batches = run_query("select '[1, 2]' #>> array['5']").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, String::new()));

    // a negative index counts from the end, and one past the start is null
    let batches = run_query("select '[1, 2]' #>> array['-1']").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "2".to_string()));

    let batches = run_query("select '[1, 2]' #>> array['-3']").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, String::new()));
}

#[tokio::test]
async fn test_long_arrow_text_index() {
    // the same rule applies to a text key which reaches an array; postgres returns null
    // here because its text `->` only looks at objects, so this is more lenient
    let batches = run_query("select '[1, 2]' ->> '0'").await.unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "1".to_string()));
}

#[tokio::test]
async fn test_json_get_unsigned_index() {
    let batches = run_query("select '[1, 2, 3]' -> arrow_cast(1, 'UInt64')")
        .await
        .unwrap();
    assert_eq!(display_val(batches).await.1, "{int=2}");
}

#[tokio::test]
async fn test_json_get_negative_index() {
    let batches = run_query("select '[1, 2, 3]' -> -1").await.unwrap();
    assert_eq!(display_val(batches).await.1, "{int=3}");

    let batches = run_query("select '[1, 2, 3]' -> -3").await.unwrap();
    assert_eq!(display_val(batches).await.1, "{int=1}");

    let batches = run_query("select '[1, 2, 3]' -> -4").await.unwrap();
    assert_eq!(display_val(batches).await.1, "{null=}");

    let batches = run_query("select '[]' -> -1").await.unwrap();
    assert_eq!(display_val(batches).await.1, "{null=}");

    let batches = run_query(r#"select json_get_str('{"a": ["x", "y"]}', 'a', -1)"#)
        .await
        .unwrap();
    assert_eq!(display_val(batches).await, (DataType::Utf8, "y".to_string()));
}
