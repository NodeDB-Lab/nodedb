use object_store::memory::InMemory;

use super::*;

#[tokio::test]
async fn one_restore_shares_a_generation_until_it_starts() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    assert_eq!(claim_generation(&store, "c/", 7).await.unwrap(), 1);
    assert_eq!(
        claim_generation(&store, "c/", 7).await.unwrap(),
        1,
        "a second node restoring the same point takes the same generation"
    );
    assert_eq!(
        claim_generation(&store, "c/", 9).await.unwrap(),
        2,
        "another point takes a new generation"
    );
    seal_generation(&store, "c/", 2).await.unwrap();
    assert_eq!(
        claim_generation(&store, "c/", 9).await.unwrap(),
        3,
        "a started generation is never taken again"
    );
    assert!(fence_of(3).unwrap() > fence_of(2).unwrap() + (1 << 39));
}

/// A store that refuses conditional creates.
#[derive(Debug)]
struct NoCreate(InMemory);

impl std::fmt::Display for NoCreate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NoCreate")
    }
}

#[async_trait::async_trait]
impl ObjectStore for NoCreate {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if matches!(opts.mode, PutMode::Create) {
            return Err(object_store::Error::NotImplemented {
                operation: "put_opts with PutMode::Create".into(),
                implementer: "NoCreate".into(),
            });
        }
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
        self.0.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn a_store_without_conditional_create_is_refused() {
    let store: Arc<dyn ObjectStore> = Arc::new(NoCreate(InMemory::new()));
    assert!(matches!(
        claim_generation(&store, "c/", 7).await,
        Err(GenerationError::ConditionalCreateUnsupported { .. })
    ));
}

#[test]
fn the_marker_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(read_generation_marker(dir.path()).unwrap(), None);
    write_generation_marker(dir.path(), 4).unwrap();
    assert_eq!(read_generation_marker(dir.path()).unwrap(), Some(4));
    remove_generation_marker(dir.path()).unwrap();
    assert_eq!(read_generation_marker(dir.path()).unwrap(), None);
}

#[test]
fn names_parse() {
    assert_eq!(parse_name("gen-0000000003.claim"), Some((3, false)));
    assert_eq!(parse_name("gen-0000000003.sealed"), Some((3, true)));
    assert_eq!(parse_name("log-1-2.bin"), None);
}
