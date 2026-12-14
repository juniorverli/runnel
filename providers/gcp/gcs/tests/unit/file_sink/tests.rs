use super::*;

#[test]
fn every_storage_error_keeps_its_own_sink_error() {
    for (error, expected) in [
        (ObjectError::Conflict, FileSinkError::Exists),
        (ObjectError::Source, FileSinkError::Source),
        (ObjectError::Integrity, FileSinkError::Integrity),
        (ObjectError::InvalidInput, FileSinkError::InvalidInput),
        (ObjectError::NotFound, FileSinkError::NotFound),
        (ObjectError::Deadline, FileSinkError::Deadline),
        (ObjectError::Storage, FileSinkError::Storage),
    ] {
        assert_eq!(map_error(error), expected, "{error}");
    }
}

#[test]
fn no_storage_error_is_folded_into_the_general_unavailable() {
    for error in [
        ObjectError::InvalidInput,
        ObjectError::NotFound,
        ObjectError::Deadline,
        ObjectError::Storage,
    ] {
        assert_ne!(map_error(error), FileSinkError::Unavailable, "{error}");
    }
}
