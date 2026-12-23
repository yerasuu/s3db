use super::*;

fn schema() -> Schema {
    Schema::new(vec![
        ColumnDef {
            name: "id".to_string(),
            kind: ValueKind::Int64,
        },
        ColumnDef {
            name: "name".to_string(),
            kind: ValueKind::Text,
        },
    ])
}

#[test]
fn validate_accepts_a_matching_row() {
    assert!(schema().validate(&[Value::Int64(1), Value::Text("a".into())]).is_ok());
}

#[test]
fn validate_rejects_the_wrong_number_of_values() {
    let err = schema().validate(&[Value::Int64(1)]).unwrap_err();
    assert!(err.to_string().contains("1 value"), "got: {err}");
}

#[test]
fn validate_rejects_a_column_type_mismatch() {
    let err = schema()
        .validate(&[Value::Text("a".into()), Value::Text("b".into())])
        .unwrap_err();
    assert!(err.to_string().contains("Int64"), "got: {err}");
}

#[test]
fn only_the_documented_kinds_are_orderable() {
    for kind in [
        ValueKind::Int64,
        ValueKind::Float64,
        ValueKind::Text,
        ValueKind::Timestamp,
        ValueKind::Bool,
    ] {
        assert!(Value::is_orderable(kind), "{kind:?} should be orderable");
    }
    for kind in [ValueKind::Bytes, ValueKind::Array, ValueKind::Json] {
        assert!(!Value::is_orderable(kind), "{kind:?} should not be orderable");
    }
}
