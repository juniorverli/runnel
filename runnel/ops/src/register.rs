//! The destinations the operator commands register before they load configuration: the one
//! registration of the build (`runnel-destinations`), which `runnel`, `runnel-transform` and `runnel-enrich` call
//! too. So `history` opens the same control store that `runnel run` writes, and a destination type
//! compiled out is reported with its missing feature.

/// Register the destinations and secret syntaxes the commands load with. Idempotent; configuration
/// loading relies on it. The source features of the registration stay off here, so no source
/// manifest is loaded by the operator binaries.
pub(crate) fn register_destinations() {
    runnel_destinations::register().expect("destination registration rejected");
}
