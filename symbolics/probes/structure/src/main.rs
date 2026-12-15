// Structural observations only. Record direct call sites in the selected
// impl methods in source order. A zero means no matching call was found.
mod imports;
use std::collections::BTreeMap;
use std::env;
use std::fs;
use syn::visit::{self, Visit};
use syn::{ExprCall, ExprMethodCall, ImplItem, Item, Type};

#[derive(Default)]
struct Calls {
    index: usize,
    first: BTreeMap<String, usize>,
    last: BTreeMap<String, usize>,
}

impl Calls {
    fn record(&mut self, name: String) {
        self.index += 1;
        self.first.entry(name.clone()).or_insert(self.index);
        self.last.insert(name, self.index);
    }
}
impl<'ast> Visit<'ast> for Calls {
    fn visit_expr_method_call(&mut self, expr: &'ast ExprMethodCall) {
        visit::visit_expr_method_call(self, expr);
        self.record(expr.method.to_string());
    }

    fn visit_expr_call(&mut self, expr: &'ast ExprCall) {
        visit::visit_expr_call(self, expr);
        if let syn::Expr::Path(p) = expr.func.as_ref() {
            self.record(p.path.segments.last().unwrap().ident.to_string());
        }
    }
}

fn main() {
    let root = env::args().nth(1).expect("path to candidate src");
    imports::observe(&root, &env::args().nth(2).expect("architecture output"));
    println!("[");
    for file in ["raft_data_plane", "raft", "raft_storage"] {
        let code = fs::read_to_string(format!("{root}/{file}.rs")).unwrap();
        for item in syn::parse_file(&code).unwrap().items {
            let Item::Impl(block) = item else { continue };
            let Type::Path(t) = &*block.self_ty else {
                continue;
            };
            let owner = t.path.segments.last().unwrap().ident.to_string();
            for item in block.items {
                let ImplItem::Fn(method) = item else { continue };
                let name = method.sig.ident.to_string();
                if !matches!(
                    name.as_str(),
                    "execute_get"
                        | "execute_write"
                        | "install_snapshot"
                        | "build_snapshot"
                        | "persist_snapshot"
                        | "append"
                ) {
                    continue;
                }
                let mut calls = Calls::default();
                calls.visit_block(&method.block);
                print!("{{:method \"{name}\" :module \"{file}\" :owner \"{owner}\"");
                for call in [
                    "is_current_leader",
                    "ensure_linearizable",
                    "get",
                    "client_write",
                    "apply",
                    "append_entries",
                    "decode_snapshot",
                    "persist_snapshot",
                    "write_all",
                    "sync_all",
                    "rename",
                ] {
                    print!(" :{call} {}", calls.first.get(call).unwrap_or(&0));
                }
                for call in ["sync_all", "log_io_completed"] {
                    print!(" :last-{call} {}", calls.last.get(call).unwrap_or(&0));
                }
                println!("}}");
            }
        }
    }
    println!("]");
}
