use super::*;
mod config_add_fields_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn config_add_fields_apply_in_order_and_honor_config_conditions() {
        let source = json!({
            "spec":{"config_normalization_rules":{
                "type":"ConfigNormalizationRules",
                "transformations":[
                    {"type":"ConfigAddFields","fields":[
                        {"type":"AddedFieldDefinition","path":["derived","name"],"value":"{{ config['name'] }}","value_type":"string"}
                    ],"condition":"{{ config['enabled'] == true }}"},
                    {"type":"ConfigAddFields","fields":[
                        {"type":"AddedFieldDefinition","path":["copy"],"value":"{{ config['derived']['name'] }}"}
                    ]}
                ]
            }}
        });
        let mut connection = json!({"config":{"name":"Pikachu","enabled":true}});
        normalize_source_config(&source, &mut connection).unwrap();
        assert_eq!(connection["config"]["derived"]["name"], "Pikachu");
        assert_eq!(connection["config"]["copy"], "Pikachu");
    }

    #[test]
    fn a_condition_that_excludes_a_field_keeps_its_unset_value_from_failing() {
        // QuickBooks flattens a legacy nested `credentials` object; Runnel keeps secrets out
        // of the config, so `client_secret` reads null and must not fail a field whose
        // condition is false.
        let source = json!({
            "spec":{"config_normalization_rules":{
                "type":"ConfigNormalizationRules",
                "config_migrations":[{"type":"ConfigMigration","description":"flatten","transformations":[
                    {"type":"ConfigAddFields","condition":"{{ config.get('credentials') is mapping and value }}","fields":[
                        {"type":"AddedFieldDefinition","path":["client_secret"],"value":"{{ config.get('client_secret') or (config.get('credentials') or {}).get('client_secret') }}","value_type":"string"}
                    ]},
                    {"type":"ConfigAddFields","condition":"{{ config.get('auth_type') is none }}","fields":[
                        {"type":"AddedFieldDefinition","path":["auth_type"],"value":"oauth2.0","value_type":"string"}
                    ]},
                    {"type":"ConfigRemoveFields","condition":"{{ config.get('credentials') is mapping }}","field_pointers":[["credentials"]]}
                ]}]
            }}
        });
        let mut connection = json!({"config":{"auth_type":"oauth2.0"}});
        normalize_source_config(&source, &mut connection).unwrap();
        assert_eq!(connection["config"], json!({"auth_type":"oauth2.0"}));
        let mut connection = json!({"config":{}});
        normalize_source_config(&source, &mut connection).unwrap();
        assert_eq!(connection["config"], json!({"auth_type":"oauth2.0"}));
    }

    #[test]
    fn config_add_fields_extend_nested_arrays_with_nulls() {
        let mut config = json!({"items":[]});
        set_config_path(
            &mut config,
            &["items".into(), "2".into(), "id".into()],
            json!(7),
        )
        .unwrap();
        assert_eq!(config, json!({"items":[null,null,{"id":7}]}));
    }

    #[test]
    fn config_add_fields_reject_non_config_templates_and_oversized_array_paths() {
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","transformations":[{"type":"ConfigAddFields","fields":[
                {"type":"AddedFieldDefinition","path":["x"],"value":"{{ record['id'] }}"}
            ]}]
        }}});
        assert_eq!(
            normalize_source_config(&source, &mut json!({"config":{}})),
            Err(ExecutionError::Unsupported)
        );

        let mut config = json!({"items":[]});
        assert_eq!(
            set_config_path(&mut config, &["items".into(), "10001".into()], json!(1)),
            Err(ExecutionError::Configuration)
        );
    }
}

mod config_migration_tests {
    use super::*;
    use serde_json::json;

    fn migration(transformations: Value) -> Value {
        json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules",
            "config_migrations":[{
                "type":"ConfigMigration","description":"rename","transformations":transformations
            }],
            "transformations":[{"type":"ConfigAddFields","fields":[
                {"type":"AddedFieldDefinition","path":["seen"],"value":"{{ config['plan'] }}"}
            ]}]
        }}})
    }

    #[test]
    fn config_migrations_run_in_order_before_normalization_on_the_in_memory_config() {
        let source = migration(json!([
            {"type":"ConfigRemapField","field_path":["plan"],"map":{"old":"new"}},
            {"type":"ConfigRemoveFields","field_pointers":[["legacy"]]},
        ]));
        let mut connection = json!({"config":{"plan":"old","legacy":1}});
        normalize_source_config(&source, &mut connection).unwrap();
        assert_eq!(
            connection["config"],
            json!({"plan":"new","seen":"new"}),
            "the normalization step must see the migrated value"
        );
    }

    #[test]
    fn config_migrations_reject_custom_code_and_unknown_shapes() {
        for transformations in [
            json!([{"type":"CustomConfigTransformation","class_name":"x.Y"}]),
            json!([{"type":"KeysToLower"}]),
        ] {
            assert_eq!(
                normalize_source_config(&migration(transformations), &mut json!({"config":{}})),
                Err(ExecutionError::Unsupported)
            );
        }
        for migrations in [
            json!([{"type":"ConfigMigration","transformations":[],"extra":1}]),
            json!([{"type":"Other","transformations":[]}]),
        ] {
            let source = json!({"spec":{"config_normalization_rules":{
                "type":"ConfigNormalizationRules","config_migrations":migrations
            }}});
            assert_eq!(
                normalize_source_config(&source, &mut json!({"config":{}})),
                Err(ExecutionError::Unsupported)
            );
        }
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","config_migrations":[{"type":"ConfigMigration"}]
        }}});
        assert_eq!(
            normalize_source_config(&source, &mut json!({"config":{}})),
            Err(ExecutionError::Configuration)
        );
    }

    #[test]
    fn config_conditions_follow_the_cdks_truthiness() {
        let add = |condition: &str, config: Value| {
            let source = json!({"spec":{"config_normalization_rules":{
                "type":"ConfigNormalizationRules",
                "transformations":[{"type":"ConfigAddFields","condition":condition,"fields":[
                    {"type":"AddedFieldDefinition","path":["added"],"value":"yes"}]}]
            }}});
            let mut connection = json!({"config":config});
            normalize_source_config(&source, &mut connection)
                .map(|()| connection["config"].get("added").is_some())
        };
        let get = "{{ config.get('key', False) }}";
        assert_eq!(add(get, json!({"key":"secret"})), Ok(true));
        assert_eq!(add(get, json!({})), Ok(false));
        assert_eq!(add(get, json!({"key":""})), Ok(false));
        assert_eq!(add(get, json!({"key":"False"})), Ok(false));
        assert_eq!(add(get, json!({"key":0})), Ok(false));
        assert_eq!(add(get, json!({"key":{"a":1}})), Ok(true));
        let get_without_default = "{{ config.get('key') }}";
        assert_eq!(add(get_without_default, json!({})), Ok(false));
        assert_eq!(add(get_without_default, json!({"key":null})), Ok(false));
        assert_eq!(add(get_without_default, json!({"key":"yes"})), Ok(true));
    }

    #[test]
    fn config_remove_fields_conditions_share_the_truthiness_rule() {
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules",
            "transformations":[{"type":"ConfigRemoveFields","field_pointers":[["gone"]],
                "condition":"{{ config.get('flag', False) }}"}]
        }}});
        let mut on = json!({"config":{"flag":"yes","gone":1}});
        normalize_source_config(&source, &mut on).unwrap();
        assert_eq!(on["config"], json!({"flag":"yes"}));
        let mut off = json!({"config":{"flag":"False","gone":1}});
        normalize_source_config(&source, &mut off).unwrap();
        assert_eq!(off["config"]["gone"], 1);
    }

    #[test]
    fn config_remove_fields_skips_missing_and_null_conditions() {
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules",
            "transformations":[{"type":"ConfigRemoveFields","field_pointers":[["gone"]],
                "condition":"{{ config.get('flag') }}"}]
        }}});
        for config in [json!({"gone":1}), json!({"flag":null,"gone":1})] {
            let mut connection = json!({"config":config.clone()});
            normalize_source_config(&source, &mut connection).unwrap();
            assert_eq!(connection["config"], config);
        }
        let mut on = json!({"config":{"flag":"yes","gone":1}});
        normalize_source_config(&source, &mut on).unwrap();
        assert_eq!(on["config"], json!({"flag":"yes"}));
    }

    #[test]
    fn a_doubling_template_fails_closed_instead_of_growing_the_config() {
        let double = json!({"type":"ConfigAddFields","fields":[
            {"type":"AddedFieldDefinition","path":["a"],"value":"{{ config['a'] ~ config['a'] }}"}
        ]});
        let migrations = json!([{"type":"ConfigMigration","transformations":vec![double; 64]}]);
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","config_migrations":migrations
        }}});
        assert!(normalize_source_config(&source, &mut json!({"config":{"a":"xx"}})).is_err());
    }

    #[test]
    fn config_migrations_are_bounded() {
        let many = json!(vec![
            json!({"type":"ConfigMigration","transformations":[]});
            65
        ]);
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","config_migrations":many
        }}});
        assert_eq!(
            normalize_source_config(&source, &mut json!({"config":{}})),
            Err(ExecutionError::Budget)
        );
    }
}

mod added_value_type_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn added_value_types_coerce_scalar_values_and_reject_lossy_integers() {
        assert_eq!(
            coerce_added_value(json!(7), AddedValueType::String).unwrap(),
            json!("7")
        );
        assert_eq!(
            coerce_added_value(json!("3.5"), AddedValueType::Number).unwrap(),
            json!(3.5)
        );
        assert_eq!(
            coerce_added_value(json!("7"), AddedValueType::Integer).unwrap(),
            json!(7)
        );
        assert_eq!(
            coerce_added_value(json!(true), AddedValueType::Boolean).unwrap(),
            json!(true)
        );
        assert_eq!(
            coerce_added_value(json!("false"), AddedValueType::Boolean).unwrap(),
            json!(false)
        );
        assert_eq!(
            coerce_added_value(json!("7.5"), AddedValueType::Integer),
            Err(ExecutionError::Configuration)
        );
    }
}

mod config_remove_fields_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn config_remove_fields_delete_nested_keys_and_null_array_items() {
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","transformations":[{
                "type":"ConfigRemoveFields","field_pointers":[
                    ["nested","items","0","private"],
                    ["nested","items","1"],
                    ["missing"]
                ]
            }]
        }}});
        let mut connection = json!({"config":{"nested":{"items":[
        {"private":"secret","keep":true},"remove-me"
    ]},"other":1}});
        normalize_source_config(&source, &mut connection).unwrap();
        assert_eq!(
            connection["config"],
            json!({"nested":{"items":[{"keep":true},null]},"other":1})
        );
    }

    #[test]
    fn config_remove_fields_condition_is_config_only_and_gates_all_paths() {
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","transformations":[{
                "type":"ConfigRemoveFields","field_pointers":[["private"]],
                "condition":"{{ config['remove_private'] == true }}"
            }]
        }}});
        let mut connection = json!({"config":{"remove_private":false,"private":"keep"}});
        normalize_source_config(&source, &mut connection).unwrap();
        assert_eq!(connection["config"]["private"], "keep");

        connection["config"]["remove_private"] = json!(true);
        normalize_source_config(&source, &mut connection).unwrap();
        assert!(connection["config"].get("private").is_none());
    }

    #[test]
    fn config_remove_fields_reject_wildcards_and_non_config_conditions() {
        for (path, condition) in [
            (json!(["private"]), json!("{{ record['id'] }}")),
            (json!(["*"]), json!("")),
        ] {
            let source = json!({"spec":{"config_normalization_rules":{
                "type":"ConfigNormalizationRules","transformations":[{
                    "type":"ConfigRemoveFields","field_pointers":[path],"condition":condition
                }]
            }}});
            assert_eq!(
                normalize_source_config(&source, &mut json!({"config":{"private":1}})),
                Err(ExecutionError::Unsupported)
            );
        }
    }

    #[test]
    fn config_remove_fields_enforces_pointer_and_array_index_budgets() {
        let oversized_path = std::iter::repeat_n("field", 65)
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","transformations":[{
                "type":"ConfigRemoveFields","field_pointers":[oversized_path]
            }]
        }}});
        assert_eq!(
            normalize_source_config(&source, &mut json!({"config":{}})),
            Err(ExecutionError::Budget)
        );

        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","transformations":[{
                "type":"ConfigRemoveFields","field_pointers":[["items","10001"]]
            }]
        }}});
        assert_eq!(
            normalize_source_config(&source, &mut json!({"config":{"items":[]}})),
            Err(ExecutionError::Budget)
        );
    }
}

mod config_remap_field_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn config_remap_field_updates_nested_values_from_static_or_config_maps() {
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","transformations":[
                {"type":"ConfigRemapField","field_path":["job","status"],
                 "map":{"queued":"pending","done":"complete"}},
                {"type":"ConfigRemapField","field_path":["job","region"],
                 "map":"{{ config['region_mapping'] }}"}
            ]
        }}});
        let mut connection = json!({"config":{
            "job":{"status":"queued","region":"eu"},
            "region_mapping":{"eu":"europe-west"}
        }});
        normalize_source_config(&source, &mut connection).unwrap();
        assert_eq!(connection["config"]["job"]["status"], "pending");
        assert_eq!(connection["config"]["job"]["region"], "europe-west");
    }

    #[test]
    fn config_remap_field_leaves_missing_or_unmapped_values_unchanged() {
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","transformations":[{
                "type":"ConfigRemapField","field_path":["status"],"map":{"done":"complete"}
            }]
        }}});
        let mut connection = json!({"config":{"status":"other","nested":{}}});
        normalize_source_config(&source, &mut connection).unwrap();
        assert_eq!(connection["config"]["status"], "other");
        assert_eq!(connection["config"]["nested"], json!({}));
    }

    #[test]
    fn config_remap_field_rejects_dynamic_paths_and_non_config_maps() {
        let source = json!({"spec":{"config_normalization_rules":{
            "type":"ConfigNormalizationRules","transformations":[{
                "type":"ConfigRemapField","field_path":["{{ config['field'] }}"],
                "map":"{{ record['mapping'] }}"
            }]
        }}});
        assert_eq!(
            normalize_source_config(&source, &mut json!({"config":{"status":"queued"}})),
            Err(ExecutionError::Unsupported)
        );
    }
}
