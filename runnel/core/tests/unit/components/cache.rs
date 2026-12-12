use super::*;
use std::borrow::Borrow;

#[test]
fn pinned_schema_and_validator_are_shared_between_calls_and_threads() {
    let first = schema_validator().unwrap();
    let second = schema_validator().unwrap();
    let schema_address = |schema: &_| Borrow::<Value>::borrow(schema) as *const Value as usize;
    let validator_address =
        |validator: &_| Borrow::<Validator>::borrow(validator) as *const Validator as usize;
    assert_eq!(schema_address(&first.0), schema_address(&second.0));
    assert_eq!(validator_address(&first.1), validator_address(&second.1));
    let expected = (schema_address(&first.0), validator_address(&first.1));
    let actual = std::thread::spawn(move || {
        let pinned = schema_validator().unwrap();
        (schema_address(&pinned.0), validator_address(&pinned.1))
    })
    .join()
    .unwrap();
    assert_eq!(expected, actual);
}
