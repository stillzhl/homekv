// Extract direct dependency edges, including grouped use declarations and
// qualified paths. Inline #[cfg(test)] modules do not describe production.
use std::collections::BTreeSet;
use std::fs;
use syn::visit::{self, Visit};
use syn::{ItemMod, ItemUse, Path, UseTree};

#[derive(Default)]
struct Imports(BTreeSet<String>);

impl Imports {
    fn collect(&mut self, tree: &UseTree, local: bool) {
        let name = match tree {
            UseTree::Group(g) => {
                for item in &g.items {
                    self.collect(item, local);
                }
                return;
            }
            UseTree::Path(p) if !local && (p.ident == "crate" || p.ident == "super") => {
                self.collect(&p.tree, true);
                return;
            }
            UseTree::Path(p) => &p.ident,
            UseTree::Name(n) => &n.ident,
            UseTree::Rename(r) => &r.ident,
            UseTree::Glob(_) => {
                if local {
                    self.0.insert("*".into());
                }
                return;
            }
        };
        if local || name == "openraft" {
            self.0.insert(name.to_string());
        }
    }
}

impl<'ast> Visit<'ast> for Imports {
    fn visit_item_mod(&mut self, item: &'ast ItemMod) {
        if !item.attrs.iter().any(|a| {
            a.path().is_ident("cfg") && a.parse_args::<syn::Ident>().is_ok_and(|id| id == "test")
        }) {
            visit::visit_item_mod(self, item);
        }
    }

    fn visit_item_use(&mut self, item: &'ast ItemUse) {
        self.collect(&item.tree, false);
    }

    fn visit_path(&mut self, path: &'ast Path) {
        let mut segments = path.segments.iter();
        if let Some(first) = segments.next() {
            if first.ident == "openraft" {
                self.0.insert("openraft".into());
            } else if first.ident == "crate" || first.ident == "super" {
                if let Some(second) = segments.next() {
                    self.0.insert(second.ident.to_string());
                }
            }
        }
        visit::visit_path(self, path);
    }
}

pub fn observe(root: &str, out: &str) {
    let mut rows = String::from("[\n");
    for module in [
        "raft_data_plane",
        "raft_network",
        "raft_transport",
        "raft_storage",
        "raft",
        "placement",
        "placement_raft",
        "routing",
        "movement",
        "rebalance",
        "placement_node",
        "group_registry",
        "group_runtime",
        "group_transport",
        "data_model",
        "client",
    ] {
        let code = fs::read_to_string(format!("{root}/{module}.rs")).unwrap();
        let mut imports = Imports::default();
        imports.visit_file(&syn::parse_file(&code).unwrap());
        rows.push_str(&format!(
            "{{:component \"{module}\" :imports #{:?}}}\n",
            imports.0
        ));
    }
    fs::write(out, rows + "]\n").unwrap();
}
