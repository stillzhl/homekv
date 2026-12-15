// Translate only the four pure rejection conditions. Pin the rest of the
// normalized method (including the rejection arms and lock/persist order).
use quote::ToTokens;
use std::fs;
use syn::visit_mut::{self, VisitMut};
use syn::{parse_quote, Expr, ExprIf, ImplItem, Item, Type};

#[derive(Default)]
struct Guards(Vec<String>);

fn tree(e: &Expr) -> String {
    match e {
        Expr::Paren(p) => tree(&p.expr),
        Expr::Binary(b) => format!(
            "[{:?},{},{}]",
            b.op.to_token_stream().to_string(),
            tree(&b.left),
            tree(&b.right)
        ),
        _ => {
            let leaf = e.to_token_stream().to_string();
            assert!(leaf
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_. ()".contains(&c)));
            format!("{leaf:?}")
        }
    }
}

impl VisitMut for Guards {
    fn visit_expr_if_mut(&mut self, expr: &mut ExprIf) {
        if matches!(&*expr.cond, Expr::Binary(_)) {
            self.0.push(tree(&expr.cond));
            *expr.cond = parse_quote!(__guard);
        }
        visit_mut::visit_expr_if_mut(self, expr);
    }
}

fn main() {
    let src = fs::read_to_string(std::env::args().nth(1).expect("raft.rs")).unwrap();
    let mut found = Vec::new();
    for item in syn::parse_file(&src).unwrap().items {
        let Item::Impl(block) = item else { continue };
        let Type::Path(t) = &*block.self_ty else {
            continue;
        };
        let Some((_, tr, _)) = block.trait_ else {
            continue;
        };
        if !t.path.is_ident("HomeKvStateMachine")
            || tr.segments.last().unwrap().ident != "RaftStateMachine"
        {
            continue;
        }
        for item in block.items {
            if let ImplItem::Fn(mut method) = item {
                if method.sig.ident == "install_snapshot" {
                    let mut guards = Guards::default();
                    guards.visit_impl_item_fn_mut(&mut method);
                    found.push((method.to_token_stream().to_string(), guards.0));
                }
            }
        }
    }
    assert_eq!(found.len(), 1, "expected one install_snapshot");
    let (method, guards) = found.pop().unwrap();
    assert_eq!(guards.len(), 4);
    println!("[{}]", guards.join(","));
    println!("{method}");
}
