//! Offline unit tests: statement text, quoting, type mapping, the planner, the recovery decision
//! table, the configuration parser, and the SQL and token clients against a loopback server.
//! No test here reaches a workspace.

mod auth;
mod config;
mod conformance;
mod contract_migration;
mod loopback;
mod planner;
mod publication;
mod sql;
