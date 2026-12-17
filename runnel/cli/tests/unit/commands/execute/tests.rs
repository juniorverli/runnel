#![allow(dead_code, unused_imports)]
#![cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
use super::*;
use crate::tests::*;

#[derive(clap::Parser)]
struct ExecutionCli {
    #[command(flatten)]
    args: ExecutionArgs,
}

#[test]
fn execution_refuses_removed_limit_flags() {
    for (flag, _) in runnel_runtime::limits::REMOVED_LIMIT_FLAGS {
        assert!(
            <ExecutionCli as clap::Parser>::try_parse_from(["runnel", flag, "10"]).is_err(),
            "{flag} must be refused"
        );
    }
}
