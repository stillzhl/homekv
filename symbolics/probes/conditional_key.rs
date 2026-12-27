// Appended to the trusted data-model integration test by symbolics/probe.
// Measure a fresh ShardData for each pair. Never read the expected AXL rows.
mod conditional_key {
    use homekv::data_model::{
        DataCommand, DataResponse, DataValue, DeleteCondition, EntryRecord, SetCondition,
        ShardData, TtlSpec,
    };
    use std::path::PathBuf;

    fn key() -> Vec<u8> {
        b"conditional".to_vec()
    }

    fn put(value: &str, condition: SetCondition) -> DataCommand {
        DataCommand::Set {
            key: key(),
            value: value.as_bytes().to_vec(),
            condition,
            ttl: TtlSpec::Clear,
            return_prev: false,
        }
    }

    fn inspect(shard: &ShardData) -> Option<EntryRecord> {
        match shard.read(&DataCommand::Inspect { key: key() }).unwrap() {
            DataResponse::Entry(entry) => entry,
            other => panic!("unexpected inspection {other:?}"),
        }
    }

    fn projected(value: &[u8]) -> &'static str {
        match value {
            b"Alice" => "Alice",
            b"Bob" => "Bob",
            other => panic!("unmodeled value {other:?}"),
        }
    }

    fn state(entry: &Option<EntryRecord>) -> &str {
        match entry {
            None => "absent",
            Some(record) => match &record.value {
                DataValue::Bytes(value) => projected(value),
                other => panic!("outside the Bytes projection {other:?}"),
            },
        }
    }

    fn observe(shard: &mut ShardData, input: &str, clock: u64) -> [String; 4] {
        let before = inspect(shard);
        let command = match input {
            "create" => put("Alice", SetCondition::IfAbsent),
            "replace" => put("Bob", SetCondition::IfPresent),
            "remove" => DataCommand::Del {
                key: key(),
                condition: DeleteCondition::IfValueEq(b"Alice".to_vec()),
                return_prev: false,
            },
            "read" => DataCommand::Get { key: key() },
            _ => panic!("unknown input {input}"),
        };
        let response = shard.apply_command(clock, None, command).unwrap();
        let after = inspect(shard);
        let reply = match (input, response) {
            ("read", DataResponse::OptBytes(value)) => {
                assert_eq!(before, after);
                value
                    .as_deref()
                    .map(projected)
                    .unwrap_or("missing")
                    .to_owned()
            }
            ("create" | "replace" | "remove", DataResponse::Mutation(m)) => {
                assert!(m.prev_value.is_none());
                assert_eq!(m.version, after.as_ref().map_or(0, |e| e.version));
                if m.applied {
                    "applied".into()
                } else {
                    // REQ-DM-CAS-004 includes the version and expiry as well as the value.
                    assert_eq!(before, after);
                    "rejected".into()
                }
            }
            (_, other) => panic!("unexpected response {other:?}"),
        };
        [
            state(&before).into(),
            input.into(),
            reply,
            state(&after).into(),
        ]
    }

    #[test]
    fn nomos_conditional_key() {
        let initial = inspect(&ShardData::new());
        let mut rows = Vec::new();
        for value in [None, Some("Alice"), Some("Bob")] {
            for input in ["create", "replace", "remove", "read"] {
                let mut shard = ShardData::new();
                if let Some(value) = value {
                    shard
                        .apply_command(10, None, put(value, SetCondition::Always))
                        .unwrap();
                }
                rows.push(observe(&mut shard, input, 20));
            }
        }
        // Exercise connected calls too. Reject a history-dependent change
        // that the independently seeded rows alone would miss.
        for inputs in [
            &["create", "create", "read"][..],
            &["create", "replace", "remove", "read"],
            &["create", "remove", "read", "create", "read"],
        ] {
            let mut shard = ShardData::new();
            for (i, input) in inputs.iter().enumerate() {
                let step = observe(&mut shard, input, 20 + i as u64);
                assert!(
                    rows.contains(&step),
                    "history changed the projected step {step:?}"
                );
            }
        }
        let out = PathBuf::from(std::env::var_os("NOMOS_OUTPUT").unwrap());
        let table = serde_json::to_vec(&(state(&initial), rows)).unwrap();
        std::fs::write(out.join("conditional-key.json"), table).unwrap();
    }
}
