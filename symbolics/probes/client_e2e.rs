// The controller appends this module to its SDK probe to share the trusted
// placement, clock and topology fixtures. Emit raw values, never a verdict.
mod client_e2e {
    use super::*;
    use homekv::data_plane_runtime::TopologyProvider;
    use homekv::placement::CatalogCommand;

    // Route each attempt to the current leader. Stop the first leader
    // after it commits, before the simulated link drops its response.
    struct ElectAfterCommit {
        node: std::sync::Weak<PlacementNode>,
        armed: AtomicBool,
    }

    #[async_trait]
    impl RequestHandlerV2 for ElectAfterCommit {
        async fn handle_v1(&self, _: Request) -> HandlerResponse {
            HandlerResponse::new(Status::MalformedRequest, vec![])
        }

        async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
            if matches!(request.payload, RequestPayloadV2::TopologyQuery { .. }) {
                return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
            }
            let node = self.node.upgrade().unwrap();
            let leader = wait_shard_leader(&node, 0).await;
            let reply = node
                .data_plane_handler(leader, BTreeMap::new(), 32, Arc::new(SystemClock))
                .handle_v2(request)
                .await;
            if self.armed.swap(false, Ordering::SeqCst) {
                assert_eq!(reply.status, Status::Ok);
                node.group_raft(0, leader)
                    .unwrap()
                    .shutdown()
                    .await
                    .unwrap();
                wait_shard_leader(&node, 0).await;
            }
            reply
        }
    }

    struct RotatingEndpoint(AtomicU64);

    #[async_trait]
    impl TopologyProvider for RotatingEndpoint {
        async fn topology_snapshot(&self, _: Option<u64>) -> Option<TopologySnapshot> {
            let epoch = self.0.load(Ordering::SeqCst);
            Some(full_sim_topology(
                *b"homekv-m9-t4-rot",
                epoch,
                &[(1, &format!("sim://node-{epoch}"))],
            ))
        }
    }

    async fn observe_limits(rows: &mut Vec<(&'static str, u64)>) {
        let clock = Arc::new(SimClock::new(1000));
        let store = ShardStore::spawn_with_clock(32, clock.clone());
        let transport = Arc::new(SimClientTransport::new(clock.clone(), 77).with_latency(30, 0));
        let handler = ShardRequestHandler::local(store.clone()).with_clock(clock.clone());
        transport.register_endpoint("sim://cold", Arc::new(handler.clone()));
        let cfg = ClientConfig::new(vec!["sim://cold".into()])
            .with_clock(clock.clone())
            .with_retry_policy(RetryPolicy {
                request_timeout_ms: 50,
                per_attempt_timeout_ms: 500,
                ..RetryPolicy::default()
            });
        let client = HomeKvClient::with_transport(cfg, transport.clone()).unwrap();
        let reply = client.counter("deadline").incr().await;
        let metrics = transport.endpoint_metrics("sim://cold").unwrap().snapshot();
        rows.push(("deadline.data-requests", metrics.v2_data_completed));
        rows.push((
            "deadline.timeout",
            u64::from(reply == Err(ClientError::Timeout)),
        ));

        let transport = Arc::new(SimClientTransport::new(clock.clone(), 17));
        let provider = Arc::new(RotatingEndpoint(AtomicU64::new(1)));
        let rotating = Arc::new(handler.with_topology_provider(provider.clone()));
        transport.register_endpoint("sim://seed", rotating.clone());
        let cfg = ClientConfig::new(vec!["sim://seed".into()])
            .with_clock(clock)
            .with_client_id(42);
        let client = HomeKvClient::with_transport(cfg, transport.clone()).unwrap();
        for epoch in 1..=32 {
            provider.0.store(epoch, Ordering::SeqCst);
            transport.register_endpoint(format!("sim://node-{epoch}"), rotating.clone());
            assert_eq!(client.topology().await.unwrap().placement_epoch, epoch);
            client.counter("pool").incr().await.unwrap();
        }
        rows.push(("pool.active", client.metrics().active_connections as u64));
        rows.push(("pool.completed", client.metrics().requests_succeeded));
        store.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nomos_client_e2e() {
        let mut rows = Vec::new();
        let root = ProbeDir::new("client-e2e");
        let node = Arc::new(
            PlacementNode::start(PlacementNodeConfig {
                node_ids: vec![1, 2, 3, 4],
                catalog_voters: [1, 2, 3],
                data_dir: root.path.clone(),
                cluster_id: *b"homekv-m9-t4-e2e",
                shards: vec![0, 7],
                drive_interval: Duration::from_millis(100),
                reconcile_interval: Duration::from_secs(5),
                heartbeat_ms: 50,
                election_min_ms: 250,
                election_max_ms: 500,
                ..PlacementNodeConfig::default()
            })
            .await
            .unwrap(),
        );
        let mut listeners = vec![];
        let mut endpoints = BTreeMap::new();
        for id in 1..=4 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            endpoints.insert(id, listener.local_addr().unwrap().to_string());
            listeners.push((id, listener));
        }
        let mut servers = vec![];
        for (id, listener) in listeners {
            servers.push(
                node.serve_data_plane_v2_listener(
                    id,
                    listener,
                    endpoints.clone(),
                    CodecLimitsV2::default(),
                    RuntimeLimits::default(),
                    64,
                    Arc::new(SystemClock),
                )
                .unwrap(),
            );
        }
        let leader = wait_shard_leader(&node, 7).await;
        let config = || ClientConfig::new(vec![endpoints[&leader].clone()]);
        let a = HomeKvClient::connect(config()).await.unwrap();
        let b = HomeKvClient::connect(config()).await.unwrap();
        let key = key_for_shard(7, "independent");
        rows.push((
            "sessions.first",
            a.counter(&key).incr().await.unwrap().try_into().unwrap(),
        ));
        rows.push((
            "sessions.second",
            b.counter(&key).incr().await.unwrap().try_into().unwrap(),
        ));
        rows.push((
            "sessions.read",
            b.counter(&key)
                .get()
                .await
                .unwrap()
                .unwrap()
                .try_into()
                .unwrap(),
        ));

        let c = HomeKvClient::connect(config().with_client_id(456))
            .await
            .unwrap();
        let key = key_for_shard(7, "movement");
        let op = DataCommand::Incr { key: key.clone() };
        let token = c.next_idempotency_token();
        let incr = || c.execute_command_with_token(op.clone(), Some(token));
        let DataResponse::Int(before) = incr().await.unwrap() else {
            panic!("expected counter")
        };
        rows.push(("movement.before", before.try_into().unwrap()));
        let state = node.committed_state().await.unwrap();
        let source = state.placements[&7].voters;
        let mut target = source;
        target[2] = (1..=4).find(|n| !source.contains(n)).unwrap();
        target.sort_unstable();
        node.catalog()
            .submit(CatalogCommand::BeginMovement {
                expected_epoch: state.placement_epoch,
                operation_id: *b"m9-e2e-move-0001",
                shard_id: 7,
                target_voters: target,
            })
            .await
            .unwrap();
        let after = wait_for(
            || async {
                let s = node.committed_state().await.ok()?;
                let p = s.placements.get(&7)?;
                (p.pending_movement.is_none() && p.voters == target).then_some(s)
            },
            Duration::from_secs(60),
            "committed movement",
        )
        .await;
        wait_shard_leader(&node, 7).await;
        rows.push((
            "movement.epoch-advance",
            after.placement_epoch.saturating_sub(state.placement_epoch),
        ));
        rows.push((
            "movement.voters-replaced",
            after.placements[&7]
                .voters
                .iter()
                .filter(|v| !source.contains(v))
                .count() as u64,
        ));
        let DataResponse::Int(replayed) = incr().await.unwrap() else {
            panic!("expected replay")
        };
        rows.push(("movement.replayed", replayed.try_into().unwrap()));
        rows.push((
            "movement.after",
            c.counter(&key).incr().await.unwrap().try_into().unwrap(),
        ));
        rows.push((
            "movement.read",
            c.counter(&key)
                .get()
                .await
                .unwrap()
                .unwrap()
                .try_into()
                .unwrap(),
        ));

        let clock = Arc::new(SimClock::new(10_000));
        let t = Arc::new(SimClientTransport::new(clock.clone(), 942));
        t.register_endpoint(
            "sim://rf3",
            Arc::new(ElectAfterCommit {
                node: Arc::downgrade(&node),
                armed: AtomicBool::new(true),
            }),
        );
        let client = HomeKvClient::with_transport(
            ClientConfig::new(vec!["sim://rf3".into()])
                .with_clock(clock)
                .with_client_id(987),
            t.clone(),
        )
        .unwrap();
        let prior = wait_shard_leader(&node, 0).await;
        t.queue_data_fault("sim://rf3", SimFault::DropResponseAndReset);
        let key = key_for_shard(0, "failover");
        let reply = tokio::time::timeout(Duration::from_secs(30), client.counter(&key).incr())
            .await
            .unwrap()
            .unwrap();
        let elected = wait_shard_leader(&node, 0).await;
        let hits = node
            .group_state_machine(0, elected)
            .unwrap()
            .data_metrics()
            .await
            .dedup_hits;
        rows.push(("failover.leader-changed", u64::from(prior != elected)));
        rows.push((
            "failover.transport-retries",
            client.metrics().retries_transport,
        ));
        rows.push(("failover.dedup-hits", hits));
        rows.push(("failover.reply", reply.try_into().unwrap()));
        rows.push((
            "failover.read",
            client
                .counter(&key)
                .get()
                .await
                .unwrap()
                .unwrap()
                .try_into()
                .unwrap(),
        ));
        for server in servers {
            server.shutdown().await;
        }
        Arc::try_unwrap(node).ok().unwrap().shutdown();
        observe_limits(&mut rows).await;
        let body = rows
            .into_iter()
            .map(|(k, v)| format!("{{:measurement {k:?} :value {v}}}"))
            .collect::<Vec<_>>()
            .join("\n");
        let out = PathBuf::from(std::env::var_os("NOMOS_OUTPUT").unwrap());
        fs::write(out.join("client_e2e.edn"), format!("[\n{body}\n]\n")).unwrap();
    }
}
