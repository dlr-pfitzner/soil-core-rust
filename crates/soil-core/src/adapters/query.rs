use crate::Message;
use crate::storage::Query;

pub(super) fn query_from_message(message: &Message) -> Query {
    Query::new(message.path.clone())
        .with_range(message.time, message.end)
        .with_depth(message.depth)
        .with_count(message.count)
}

pub(super) fn apply_query(message: &mut Message, query: &Query) {
    message.time = query.start;
    message.end = query.end;
    message.depth = query.depth;
    message.count = query.count;
}
