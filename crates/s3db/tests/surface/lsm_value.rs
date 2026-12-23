use s3db::lsm::value::*;

#[test]
fn kind_matches_the_variant() {
    assert_eq!(Value::Int64(1).kind(), ValueKind::Int64);
    assert_eq!(Value::Float64(1.0).kind(), ValueKind::Float64);
    assert_eq!(Value::Text("x".into()).kind(), ValueKind::Text);
    assert_eq!(Value::Bytes(vec![1]).kind(), ValueKind::Bytes);
    assert_eq!(Value::Timestamp(1).kind(), ValueKind::Timestamp);
    assert_eq!(Value::Bool(true).kind(), ValueKind::Bool);
    assert_eq!(Value::Array(vec![]).kind(), ValueKind::Array);
    assert_eq!(Value::Json(serde_json::Value::Null).kind(), ValueKind::Json);
}

#[test]
fn value_round_trips_through_messagepack() {
    for value in [
        Value::Int64(-5),
        Value::Float64(1.5),
        Value::Text("hello".into()),
        Value::Bytes(vec![1, 2, 3]),
        Value::Timestamp(1_700_000_000_000),
        Value::Bool(true),
        Value::Array(vec![Value::Int64(1), Value::Text("nested".into())]),
        Value::Json(serde_json::json!({"a": 1})),
    ] {
        let bytes = rmp_serde::to_vec_named(&value).unwrap();
        let back: Value = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(back, value);
    }
}
