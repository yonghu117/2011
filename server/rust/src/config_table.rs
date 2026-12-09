//! Dynamic config tables: author-published, read-only JSON read by table name.

/// Result of reading a config table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigRead {
    /// The table's current content as JSON text. Shared, so repeated reads of
    /// an unchanged table do not copy it.
    Ready(std::rc::Rc<str>),
    /// First read on this Worker: the table is loading. Read again on a later tick.
    Pending,
    /// The game has no table with this name.
    NotFound,
    /// The table could not be loaded. This is not an empty table.
    Unavailable,
}
