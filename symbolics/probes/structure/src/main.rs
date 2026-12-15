// Structural observations only. Call ordinals are local to each method.
// A zero means no matching call site was found.
mod imports;
use std::collections::BTreeMap;
use std::env;
use std::fs;
use syn::visit::{self, Visit};
use syn::{Expr, ExprCall, ExprMethodCall, ImplItem, Item, Type};

#[derive(Default)]
struct Calls {
    index: usize,
    sites: BTreeMap<String, Vec<usize>>,
    last_success: usize,
    deferred: usize,
}

impl Calls {
    fn record(&mut self, name: String) {
        self.index += 1;
        self.sites.entry(name).or_default().push(self.index);
    }

    fn first(&self, name: &str) -> usize {
        self.sites.get(name).map_or(0, |v| v[0])
    }

    fn last(&self, name: &str) -> usize {
        self.sites.get(name).map_or(0, |v| v[v.len() - 1])
    }
}

// A queue submission must carry a completion closure. A free-standing
// callback in append is a different observation.
#[derive(Default)]
struct Callback(bool);

impl<'ast> Visit<'ast> for Callback {
    fn visit_expr_closure(&mut self, expr: &'ast syn::ExprClosure) {
        let mut nested = Calls::default();
        nested.visit_expr(&expr.body);
        self.0 |= nested.first("log_io_completed") > 0;
    }
}

impl<'ast> Visit<'ast> for Calls {
    fn visit_expr_method_call(&mut self, expr: &'ast ExprMethodCall) {
        visit::visit_expr_method_call(self, expr);
        self.record(expr.method.to_string());
        if expr.method == "log_io_completed" {
            if let Some(Expr::Call(arg)) = expr.args.first() {
                if matches!(&*arg.func, Expr::Path(p) if p.path.is_ident("Ok")) {
                    self.last_success = self.index;
                }
            }
        }
        if expr.method == "submit_append_async" {
            let mut callback = Callback::default();
            for arg in &expr.args {
                callback.visit_expr(arg);
            }
            if callback.0 {
                self.deferred = self.index;
            }
        }
    }

    fn visit_expr_call(&mut self, expr: &'ast ExprCall) {
        visit::visit_expr_call(self, expr);
        if let Expr::Path(p) = expr.func.as_ref() {
            self.record(p.path.segments.last().unwrap().ident.to_string());
        }
    }
}

fn observe_store(store: &BTreeMap<String, Calls>, calls: &Calls) {
    let absent = Calls::default();
    let helper = |name: &str| store.get(name).unwrap_or(&absent);
    let submit = helper("submit_append_async");
    let flush = helper("flush_batch");
    let write = if calls.first("submit_append_async") == 0 {
        helper("append_entries")
    } else {
        flush
    };
    // Distinguish sync sites for the active and new segments from a
    // possible later sync during rollback. Metadata uses its own ordinals.
    let meta = helper("write_meta_image");
    for (key, pos) in [
        ("last-success", calls.last_success),
        ("deferred", calls.deferred),
        ("enqueue", submit.first("push_back")),
        ("driver", submit.first("spawn_flush_driver")),
        (
            "run-loop",
            helper("spawn_flush_driver").first("run_flush_loop"),
        ),
        ("flush", helper("run_flush_loop").first("flush_batch")),
        ("wal-write", write.first("write_all")),
        ("wal-sync", write.first("sync_all")),
        (
            "wal-sync-next",
            write
                .sites
                .get("sync_all")
                .and_then(|v| v.get(1))
                .copied()
                .unwrap_or(0),
        ),
        ("wal-meta", write.first("write_meta_image")),
        ("batch-callback", flush.first("cb")),
        ("batch-reply", flush.first("send")),
        ("meta-write", meta.first("write_all")),
        ("meta-sync", meta.first("sync_all")),
        ("meta-rename", meta.first("rename")),
        ("meta-dir-sync", meta.last("sync_all")),
    ] {
        print!(" :{key} {pos}");
    }
}

fn main() {
    let root = env::args().nth(1).expect("path to candidate src");
    imports::observe(&root, &env::args().nth(2).expect("architecture output"));
    println!("[");
    for file in ["raft_data_plane", "raft", "raft_storage"] {
        let code = fs::read_to_string(format!("{root}/{file}.rs")).unwrap();
        let mut store = BTreeMap::new();
        let mut methods = Vec::new();
        for item in syn::parse_file(&code).unwrap().items {
            let Item::Impl(block) = item else { continue };
            let Type::Path(t) = &*block.self_ty else {
                continue;
            };
            let owner = t.path.segments.last().unwrap().ident.to_string();
            for item in block.items {
                let ImplItem::Fn(method) = item else { continue };
                if method.attrs.iter().any(|a| {
                    a.path().is_ident("cfg")
                        && a.parse_args::<syn::Ident>().is_ok_and(|id| id == "test")
                }) {
                    continue;
                }
                let name = method.sig.ident.to_string();
                let mut calls = Calls::default();
                calls.visit_block(&method.block);
                if matches!(
                    name.as_str(),
                    "execute_get"
                        | "execute_write"
                        | "install_snapshot"
                        | "build_snapshot"
                        | "persist_snapshot"
                        | "append"
                ) {
                    methods.push((owner.clone(), name, calls));
                } else if owner == "HomeKvRaftLogStore" && block.trait_.is_none() {
                    assert!(
                        store.insert(name, calls).is_none(),
                        "ambiguous store method"
                    );
                }
            }
        }
        for (owner, name, calls) in methods {
            print!("{{:method \"{name}\" :module \"{file}\" :owner \"{owner}\"");
            for call in [
                "is_current_leader",
                "ensure_linearizable",
                "get",
                "client_write",
                "apply",
                "append_entries",
                "submit_append_async",
                "decode_snapshot",
                "cross_check_snapshot",
                "persist_snapshot",
                "write_all",
                "sync_all",
                "rename",
            ] {
                print!(" :{call} {}", calls.first(call));
            }
            print!(" :last-sync_all {}", calls.last("sync_all"));
            print!(" :last-decode_snapshot {}", calls.last("decode_snapshot"));
            observe_store(&store, &calls);
            println!("}}");
        }
    }
    println!("]");
}
