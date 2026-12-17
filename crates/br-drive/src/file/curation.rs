use service_engine::pipeline::Ops;
use uuid::Uuid;

use super::aggregate::{FileCause, FileEvent, FileRow};
use super::pages::{Page, PageCause, PageKey, PageRecord};
use super::store;
use crate::facts::{self, FactMeta};
use crate::fault::{DriveFault, codes};
use crate::host::DriveHost;

pub async fn drive_of(ops: &mut Ops<'_>, file_id: Uuid) -> Result<Option<Uuid>, DriveFault> {
    Ok(store::drive_of(ops.connection(), file_id).await?)
}

/// Writes the host's free JSON on a file, asking the host's gate
/// (`DriveRequest::SetMetadata`) on behalf of `principal` first.
pub async fn set_metadata<H: DriveHost>(
    ops: &mut Ops<'_>,
    principal: &H,
    file_id: Uuid,
    metadata: serde_json::Value,
) -> Result<(), DriveFault> {
    let mut file = ops
        .load::<FileRow<H>>(&file_id)
        .await?
        .ok_or(DriveFault::Refused(codes::FILE_NOT_FOUND))?;
    file.set_metadata_gate(principal).require()?;
    if file.metadata == metadata {
        return Err(DriveFault::Refused(codes::NOTHING_TO_CHANGE));
    }
    file.metadata = metadata.clone();
    let meta = FactMeta::of(principal, ops.now().as_datetime());
    file.record(FileEvent::MetadataChanged { metadata }, &meta);
    facts::save(ops, &mut file).await?;
    crate::file::file_changed::<H>(ops, &file, FileCause::MetadataChanged)?;
    Ok(())
}

/// Rewrites the markdown of one page of a file, asking the host's gate
/// (`DriveRequest::EditPage`) on behalf of `principal` first. A host calls it
/// in its own mutation, so that the page and the host's own row commit
/// together. The registered `<p>EditPage` gesture is this function.
pub async fn edit_page_markdown<H: DriveHost>(
    ops: &mut Ops<'_>,
    principal: &H,
    file_id: Uuid,
    number: i32,
    markdown: String,
) -> Result<(), DriveFault> {
    let file = ops
        .load::<FileRow<H>>(&file_id)
        .await?
        .ok_or(DriveFault::Refused(codes::FILE_NOT_FOUND))?;
    file.edit_page_gate(principal).require()?;
    let key = PageKey {
        file_id: file.id,
        number,
    };
    let mut page = ops
        .load::<PageRecord<H>>(&key)
        .await?
        .ok_or(DriveFault::Refused(codes::PAGE_NOT_FOUND))?;
    let meta = FactMeta::of(principal, ops.now().as_datetime());
    page.edit(markdown, &meta);
    facts::save(ops, &mut page).await?;
    ops.impact_caused::<Page, _>(&key, PageCause::Edited)?;
    Ok(())
}
