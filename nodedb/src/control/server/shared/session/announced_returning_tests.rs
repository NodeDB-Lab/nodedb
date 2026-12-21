use super::*;
use crate::control::server::response_shape::schema::OutputColumn;
use crate::control::server::response_shape::types::DdlColType;

fn schema(is_star: bool) -> OutputSchema {
    OutputSchema {
        columns: vec![OutputColumn {
            display_name: "n".into(),
            lookup_key: "n".into(),
            ty: DdlColType::Int8,
        }],
        is_star,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    }
}

#[tokio::test]
async fn a_named_list_is_announced_inside_its_scope_only() {
    let named = schema(false);
    let inside = with_announced_returning(Some(&named), async { announced_returning() }).await;
    assert_eq!(
        inside,
        Some(vec![AnnouncedColumn {
            name: "n".into(),
            ty: "int8".into(),
        }])
    );
    assert_eq!(announced_returning(), None);
    let star = schema(true);
    assert_eq!(
        with_announced_returning(Some(&star), async { announced_returning() }).await,
        None
    );
}
