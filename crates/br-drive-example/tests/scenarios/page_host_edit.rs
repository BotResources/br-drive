//! `br_drive::edit_page_markdown`: a host edits a page of a file in a
//! mutation of its own, with a row of its own. The page and the host row
//! commit together; a page edit that the library refuses keeps both as they
//! were.

use uuid::Uuid;

use crate::harness::runner::{RUNNER_SCOPE, Report, finish_job, install_render_rule, report};
use crate::harness::upload::{UploadRequest, upload_processed};
use crate::harness::{
    JobsStandIn, World, error_code, manager_passport, next_page_delta, ok, pages_subscription,
    passport, service_passport,
};

const SOURCE: &[u8] = b"a document whose page a host edits";
const RENAME_WITH_PAGE: &str = "mutation($id:UUID!,$name:String!,$f:UUID!,$n:Int!,$m:String!){\
    workspaceRenameWithPage(id:$id,name:$name,fileId:$f,number:$n,markdown:$m){success}}";

async fn workspace_name(world: &World, passport: &str, workspace: Uuid) -> serde_json::Value {
    let response = world
        .gql(
            passport,
            "query($id:UUID!){workspaceWorkspace(id:$id){name}}",
            serde_json::json!({ "id": workspace }),
        )
        .await;
    ok(&response)["workspaceWorkspace"]["name"].clone()
}

#[tokio::test]
async fn the_host_edits_a_page_and_its_own_row_in_one_mutation() {
    // Given: a workspace with a file whose runner reported one page
    let world = World::start("pod-page-host-edit").await;
    let jobs = JobsStandIn::attach(&world).await;
    install_render_rule(&world, &manager_passport(Uuid::now_v7(), "Ada")).await;
    let owner = passport(Uuid::now_v7());
    let runner = service_passport(&[RUNNER_SCOPE]);
    let workspace = world.create_workspace(&owner, "library").await;
    let file_id = upload_processed(
        &world,
        &owner,
        &UploadRequest::text(workspace, "", "edit.txt", SOURCE),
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
            pages: vec![(1, "first as rendered")],
            origin: None,
            indexer: None,
            done: true,
        },
    )
    .await);
    finish_job(&world, &jobs, job_id).await;
    world.await_state(&owner, file_id, "READY").await;
    let mut pages = pages_subscription(&world, &owner, file_id).await;

    // When: the owner renames the workspace and corrects the page in one
    // host mutation
    ok(&world
        .gql(
            &owner,
            RENAME_WITH_PAGE,
            serde_json::json!({
                "id": workspace, "name": "corrected library",
                "f": file_id, "n": 1, "m": "first as corrected",
            }),
        )
        .await);

    // Then: the page travels as an edit and the host row holds the new name
    let edited = next_page_delta(&mut pages, |node| {
        node["__typename"] == "DriveUpsert" && node["cause"]["kind"] == "Edited"
    })
    .await;
    assert_eq!(edited["view"]["markdown"], "first as corrected");
    assert_eq!(edited["view"]["origin"], "EDITED");
    assert_eq!(
        workspace_name(&world, &owner, workspace).await,
        "corrected library"
    );

    // When: the same mutation names a page that does not exist
    let refused = world
        .gql(
            &owner,
            RENAME_WITH_PAGE,
            serde_json::json!({
                "id": workspace, "name": "never kept",
                "f": file_id, "n": 7, "m": "no such page",
            }),
        )
        .await;

    // Then: the library refuses the page edit and the host row is not written
    assert_eq!(error_code(&refused), "PAGE_NOT_FOUND");
    assert_eq!(
        workspace_name(&world, &owner, workspace).await,
        "corrected library"
    );
    let stored = world.file_pages(&owner, file_id).await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0]["markdown"], "first as corrected");

    world.cleanup().await;
}
