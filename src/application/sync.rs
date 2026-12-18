use std::sync::Arc;

use super::ports::Journal;

pub(crate) struct ReadJournal(pub Arc<dyn Journal>);

pub(crate) struct Query<'a> {
    pub token: &'a str,
    pub cursor: Option<&'a str>,
}

pub(crate) struct Page {
    // Состав и права доступа к событиям определяет Messages.
    pub items: Vec<Box<serde_json::value::RawValue>>,
    pub cursor: String,
    pub has_more: bool,
}

pub(crate) enum ReadError {
    InvalidCursor,
    ExpiredCursor,
    Unavailable,
}

impl ReadJournal {
    pub async fn execute(&self, query: Query<'_>) -> Result<Page, ReadError> {
        let page = self.0.read(query.token, query.cursor).await?;
        if page.cursor.is_empty() || (page.has_more && Some(page.cursor.as_str()) == query.cursor) {
            return Err(ReadError::Unavailable);
        }
        Ok(page)
    }
}
