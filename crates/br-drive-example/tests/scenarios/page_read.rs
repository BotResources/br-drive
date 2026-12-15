//! `br_drive::read_pages` and `br_drive::read_page`: a host reads the text of
//! a file's pages on a connection it gives, without SQL on the `drive` tables
//! and without a gate — what a host that keeps its own search copy does when a
//! page fact reaches it.

use br_drive::PageOrigin;
use uuid::Uuid;

use crate::harness::runner::{RUNNER_SCOPE, Report, finish_job, install_render_rule, report};
use crate::harness::upload::{UploadRequest, upload_processed};
use crate::harness::{JobsStandIn, World, manager_passport, ok, passport, service_passport};

const SOURCE: &[u8] = b"a document whose pages a host reads";

#[tokio::test]
async fn the_host_reads_the_pages_of_a_file_on_its_own_connection() {
    // Given: a file whose runner reported two pages, the second one then
    // corrected by its owner
    let world = World::start("pod-page-read").await;
    let jobs = JobsStandIn::attach(&world).await;
    install_render_rule(&world, &manager_passport(Uuid::now_v7(), "Ada")).await;
    let owner = passport(Uuid::now_v7());
    let runner = service_passport(&[RUNNER_SCOPE]);
    let drive = world.create_workspace(&owner, "library").await;
    let file_id = upload_processed(
        &world,
        &owner,
        &UploadRequest::text(drive, "", "read.txt", SOURCE),
    )
    .await;
    world.await_source_promoted(file_id).await;
    let job_id = world.await_job(file_id).await;
    ok(&report(
        &world,
        &runner,
        file_id,
        Report {
            job_id,
            pages: vec![(1, "first as rendered"), (2, "second as rendered")],
            origin: None,
            indexer: None,
            done: true,
        },
    )
    .await);
    finish_job(&world, &jobs, job_id).await;
    world.await_state(&owner, file_id, "READY").await;
    ok(&world
        .gql(
            &owner,
            "mutation($f:UUID!,$n:Int!,$m:String!){workspaceEditPage(fileId:$f,number:$n,markdown:$m){success}}",
            serde_json::json!({ "f": file_id, "n": 2, "m": "second as corrected" }),
        )
        .await);

    // When: the host reads them in a transaction of its own
    let mut tx = world.db.app.begin().await.expect("a transaction");
    let all = br_drive::read_pages(&mut tx, file_id)
        .await
        .expect("read the pages");
    let second = br_drive::read_page(&mut tx, file_id, 2)
        .await
        .expect("read one page");
    let missing = br_drive::read_page(&mut tx, file_id, 3)
        .await
        .expect("read a missing page");
    let unknown = br_drive::read_pages(&mut tx, Uuid::now_v7())
        .await
        .expect("read an unknown file");
    tx.rollback().await.expect("roll back");

    // Then: every page in order, the one page as the list holds it, and
    // nothing for a page or a file that does not exist
    let texts: Vec<(i32, &str, PageOrigin)> = all
        .iter()
        .map(|page| (page.number, page.markdown.as_str(), page.origin))
        .collect();
    assert_eq!(
        texts,
        vec![
            (1, "first as rendered", PageOrigin::Runner),
            (2, "second as corrected", PageOrigin::Edited),
        ]
    );
    assert_eq!(second.as_ref(), all.get(1));
    assert_eq!(missing, None);
    assert!(unknown.is_empty());

    world.cleanup().await;
}
