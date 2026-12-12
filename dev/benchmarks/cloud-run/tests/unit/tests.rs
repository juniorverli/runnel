use super::*;

fn profile(grouping: Grouping) -> WorkloadProfile {
    WorkloadProfile {
        schema_version: 1,
        region: "europe-west2".into(),
        cadence_default_minutes: 15,
        grouping: grouping.clone(),
        connections: (0..20)
            .map(|i| ConnectionWorkload {
                connection_id: format!("c{i}"),
                cadence_minutes: (i == 0).then_some(10),
                group: if grouping == Grouping::Grouped {
                    "shared".into()
                } else {
                    format!("g{i}")
                },
            })
            .collect(),
    }
}

fn samples(profile: &WorkloadProfile) -> MeasurementSet {
    MeasurementSet {
        schema_version: 1,
        region: profile.region.clone(),
        grouping: profile.grouping.clone(),
        samples: profile
            .connections
            .iter()
            .flat_map(|connection| {
                ["job", "service"].map(|topology| Measurement {
                    sample_id: format!("{topology}-{}", connection.connection_id),
                    topology: topology.into(),
                    connection_id: connection.connection_id.clone(),
                    group: connection.group.clone(),
                    concurrency: profile
                        .connections
                        .iter()
                        .filter(|item| item.group == connection.group)
                        .count() as u32,
                    started_at_utc: "2026-09-28T10:00:00Z".into(),
                    startup_ms: 1000,
                    peak_memory_bytes: 1024,
                    metrics_export_reference: "gs://benchmark/metrics.json".into(),
                    startup_observation_count: 1,
                    memory_observation_count: 1,
                    duration_ms: 2000,
                    allocated_vcpu: 1.0,
                    allocated_memory_gib: 1.0,
                    billable_vcpu_seconds: 2.0,
                    billable_gib_seconds: 2.0,
                    billed_requests: if topology == "service" { 1 } else { 0 },
                    billing_export_reference: "billing-export-row".into(),
                })
            })
            .collect(),
    }
}

#[test]
fn plan_has_both_topologies_default_cadence_and_override() {
    let p = profile(Grouping::Grouped);
    let plan = plan_trials(b"profile", &p);
    assert_eq!(plan.trials.len(), 40);
    assert_eq!(plan.trials[0].cadence_minutes, 10);
    assert_eq!(plan.trials[1].cadence_minutes, 15);
    assert_eq!(plan.trials[0].concurrent_configurations, 20);
}

#[test]
fn rejects_incomplete_measurements_and_profile() {
    let p = profile(Grouping::PerConnection);
    let mut set = samples(&p);
    set.samples.pop();
    assert!(validate_measurements(&p, &set).is_err());
    let mut set = samples(&p);
    set.samples[0].billable_vcpu_seconds = 0.0;
    set.samples[0].billable_gib_seconds = 0.0;
    set.samples[0].billed_requests = 0;
    assert!(validate_measurements(&p, &set).is_err());
    let mut set = samples(&p);
    set.samples[0].topology = "job".into();
    set.samples[0].billed_requests = 1;
    assert!(validate_measurements(&p, &set).is_err());
    let mut set = samples(&p);
    set.samples[0].metrics_export_reference.clear();
    assert!(validate_measurements(&p, &set).is_err());
    let mut set = samples(&p);
    set.samples[0].memory_observation_count = 0;
    assert!(validate_measurements(&p, &set).is_err());
    let mut set = samples(&p);
    set.samples[0].started_at_utc = "not-a-timestamp".into();
    assert!(validate_measurements(&p, &set).is_err());
    let mut set = samples(&p);
    set.samples[0].started_at_utc = "2026-09-28T11:00:00+01:00".into();
    assert!(validate_measurements(&p, &set).is_err());
    let mut invalid = p;
    invalid.connections.pop();
    assert!(validate_profile(&invalid).is_err());
}

#[test]
fn concurrency_must_be_demonstrated_by_overlapping_measurement_windows() {
    let p = profile(Grouping::Grouped);
    let mut set = samples(&p);
    for sample in &mut set.samples {
        if sample.connection_id == "c0" {
            sample.started_at_utc = "2026-09-28T11:00:00Z".into();
        }
    }
    assert!(
        validate_measurements(&p, &set)
            .unwrap_err()
            .contains("overlapped")
    );
}

#[test]
fn baseline_absence_is_pending_and_estimates_are_not_accepted_as_baselines() {
    let profile = profile(Grouping::Grouped);
    let result = build_cost_result(
        profile.clone(),
        samples(&profile),
        Rates {
            currency: "USD".into(),
            region: profile.region.clone(),
            cost_basis: CostBasis::Effective,
            vcpu_second: 1.0,
            gib_second: 1.0,
            request: 1.0,
            shared_gcs_storage_excluded: true,
            shared_gcs_network_excluded: true,
            source: "rate card".into(),
            effective_date: "2026-09-28".into(),
        },
        None,
        "hash".into(),
    )
    .unwrap();
    let output = serde_json::to_value(result).unwrap();
    assert_eq!(output["comparison"], "pending");
    assert!(output["baseline"].is_null());
    assert!(output["baseline_comparison"].is_null());
    assert!(output["comparison_provenance"].is_null());
    let baseline = Baseline {
        schema_version: 1,
        workload_sha256: "hash".into(),
        region: "region".into(),
        monthly_execution_cost: 50.0,
        currency: "USD".into(),
        cost_basis: CostBasis::List,
        measured: false,
        provenance: "declared inventory".into(),
        shared_gcs_storage_excluded: true,
        shared_gcs_network_excluded: true,
    };
    assert!(
        validate_baseline(
            Some(&baseline),
            "hash",
            "region",
            &Rates {
                currency: "USD".into(),
                region: "region".into(),
                cost_basis: CostBasis::Effective,
                vcpu_second: 1.0,
                gib_second: 1.0,
                request: 1.0,
                shared_gcs_storage_excluded: true,
                shared_gcs_network_excluded: true,
                source: "rate card".into(),
                effective_date: "2026-09-28".into(),
            }
        )
        .is_err()
    );
    let mut mismatched_basis = baseline;
    mismatched_basis.measured = true;
    assert!(
        validate_baseline(
            Some(&mismatched_basis),
            "hash",
            "region",
            &Rates {
                currency: "USD".into(),
                region: "region".into(),
                cost_basis: CostBasis::Effective,
                vcpu_second: 1.0,
                gib_second: 1.0,
                request: 1.0,
                shared_gcs_storage_excluded: true,
                shared_gcs_network_excluded: true,
                source: "effective billing rates".into(),
                effective_date: "2026-09-28".into(),
            }
        )
        .is_err()
    );
}

/// Where the reference Terraform module's `variables.tf` is read from, in order:
/// `<deploy_dir>/gcp/variables.tf` when `deploy_dir` is given (the file must be readable),
/// then `infrastructure/terraform/variables.tf` under `repository_root` when it exists, and
/// otherwise nothing: `require` turns the missing file into a panic.
fn locate_terraform_variables(
    deploy_dir: Option<&std::path::Path>,
    repository_root: &std::path::Path,
    require: bool,
) -> Option<String> {
    if let Some(directory) = deploy_dir {
        let path = directory.join("gcp/variables.tf");
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
        return Some(text);
    }
    let legacy = repository_root.join("infrastructure/terraform/variables.tf");
    if let Ok(text) = std::fs::read_to_string(&legacy) {
        return Some(text);
    }
    assert!(!require, "deployment repository not available");
    eprintln!(
        "skipped: set RUNNEL_DEPLOY_DIR to the runnel-deploy checkout to check the Terraform module"
    );
    None
}

/// The Terraform module's `variables.tf` for the checks below, or `None` when the
/// deployment repository is not available and `RUNNEL_REQUIRE_DEPLOY_CONTRACT=1` is unset.
fn terraform_variables() -> Option<String> {
    let deploy_dir = std::env::var_os("RUNNEL_DEPLOY_DIR");
    let require = std::env::var("RUNNEL_REQUIRE_DEPLOY_CONTRACT").is_ok_and(|v| v == "1");
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    locate_terraform_variables(
        deploy_dir.as_deref().map(std::path::Path::new),
        &root,
        require,
    )
}

#[test]
fn terraform_helper_requires_the_file_when_asked() {
    let missing = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("no-such-checkout");
    assert!(locate_terraform_variables(None, &missing, false).is_none());
    let result = std::panic::catch_unwind(|| locate_terraform_variables(None, &missing, true));
    assert!(result.is_err(), "a required file must not be skipped");
    let unreadable =
        std::panic::catch_unwind(|| locate_terraform_variables(Some(&missing), &missing, false));
    assert!(
        unreadable.is_err(),
        "an explicit deploy dir must be readable"
    );
}

#[test]
fn terraform_candidate_has_separate_identities_scoped_data_and_scales_to_zero() {
    let Some(tf) = terraform_variables() else {
        return;
    };
    let tf = tf.as_str();
    assert!(tf.contains("local.distinct_identities"));
    assert!(tf.contains("must be distinct"));
    assert!(tf.contains("must be a dedicated identity"));
    assert!(tf.contains("roles/run.invoker"));
    assert!(tf.contains("benchmark_service_account"));
    assert!(!tf.contains("scheduler_invokes_job"));
    assert!(!tf.contains("scheduler_invokes_job"));
    assert!(tf.contains("resource \"google_cloud_scheduler_job\" \"connection_schedule\""));
    assert!(tf.contains("schedule         = local.schedule"));
    assert!(tf.contains("time_zone        = \"Etc/UTC\""));
    assert!(tf.contains("service_account_email = var.scheduler_service_account"));
    assert!(tf.contains("audience              = google_cloud_run_v2_service.candidate.uri"));
    assert!(tf.contains("connection_config_file"));
    assert!(tf.contains("attempt_deadline = \"1800s\""));
    assert!(tf.contains("roles/secretmanager.secretAccessor"));
    assert!(tf.contains("google_storage_managed_folder_iam_member"));
    assert!(tf.contains("uniform_bucket_level_access"));
    assert!(tf.contains("min_instance_count = 0"));
    assert!(tf.contains("serviceAccount:${var.scheduler_service_account}"));
    assert!(!tf.contains("serviceAccount:default"));
    assert!(only_exact_oauth_bucket_grant(tf));
}

/// Connection data remains folder-scoped. The sole bucket-level exception is an IAM
/// condition matching one credential's guard object; it grants no bucket-wide listing.
fn only_exact_oauth_bucket_grant(tf: &str) -> bool {
    if tf.contains("google_storage_bucket_iam_binding")
        || tf.contains("google_storage_bucket_iam_policy")
    {
        return false;
    }
    let grants = tf
        .split("\"google_storage_bucket_iam_member\"")
        .skip(1)
        .collect::<Vec<_>>();
    let [grant] = grants.as_slice() else {
        return false;
    };
    let grant = grant.split("\n}\n").next().unwrap_or_default();
    let statements = grant.lines().map(str::trim).collect::<BTreeSet<_>>();
    grant.trim_start().starts_with("\"runtime_oauth_coordination\" {")
        && [
            "for_each = var.rotating_secret_ids",
            "bucket   = local.oauth_coordination_bucket",
            "role     = \"roles/storage.objectAdmin\"",
            "member   = local.runtime_member",
            "condition {",
            "expression  = \"resource.name == 'projects/_/buckets/${local.oauth_coordination_bucket}/objects/oauth-rotations/${sha256(\"projects/${var.project_id}/secrets/${each.value}\")}/guard.json'\"",
        ]
        .iter()
        .all(|statement| statements.contains(statement))
}

#[test]
fn terraform_candidate_rejects_broad_or_additional_bucket_grants() {
    let Some(tf) = terraform_variables() else {
        return;
    };
    let tf = tf.as_str();
    assert!(only_exact_oauth_bucket_grant(tf));
    for changed in [
        tf.replace("resource.name == '", "resource.name.startsWith('"),
        tf.replace("/guard.json'", "/'"),
        tf.replace(
            "for_each = var.rotating_secret_ids",
            "for_each = var.secret_ids",
        ),
        tf.replace(
            "member   = local.runtime_member",
            "member   = local.scheduler_member",
        ),
        format!("{tf}\nresource \"google_storage_bucket_iam_member\" \"broad\" {{}}\n"),
        format!("{tf}\nresource  \"google_storage_bucket_iam_member\" \"broad\" {{}}\n"),
        format!("{tf}\nresource \"google_storage_bucket_iam_binding\" \"broad\" {{}}\n"),
        format!("{tf}\nresource \"google_storage_bucket_iam_policy\" \"broad\" {{}}\n"),
    ] {
        assert!(!only_exact_oauth_bucket_grant(&changed));
    }
}

#[test]
fn monthly_cost_uses_measured_billable_units_and_not_elapsed_allocation() {
    let p = profile(Grouping::PerConnection);
    let mut set = samples(&p);
    let rates = Rates {
        currency: "USD".into(),
        region: p.region.clone(),
        cost_basis: CostBasis::Effective,
        vcpu_second: 1.0,
        gib_second: 2.0,
        request: 3.0,
        shared_gcs_storage_excluded: true,
        shared_gcs_network_excluded: true,
        source: "rate card".into(),
        effective_date: "2026-09-28".into(),
    };
    let initial = monthly_costs(&set.samples, &p, &rates).unwrap();
    for sample in &mut set.samples {
        sample.duration_ms *= 100;
        sample.allocated_vcpu *= 100.0;
        sample.allocated_memory_gib *= 100.0;
    }
    assert_eq!(monthly_costs(&set.samples, &p, &rates).unwrap(), initial);
}

#[test]
fn rejects_measurement_cost_overflow() {
    let p = profile(Grouping::PerConnection);
    let mut set = samples(&p);
    set.samples[0].billable_vcpu_seconds = f64::MAX;
    let rates = Rates {
        currency: "USD".into(),
        region: p.region.clone(),
        cost_basis: CostBasis::Effective,
        vcpu_second: 2.0,
        gib_second: 0.0,
        request: 0.0,
        shared_gcs_storage_excluded: true,
        shared_gcs_network_excluded: true,
        source: "rate card".into(),
        effective_date: "2026-09-28".into(),
    };
    assert!(monthly_costs(&set.samples, &p, &rates).is_err());
}
