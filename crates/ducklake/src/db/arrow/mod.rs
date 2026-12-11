mod decoding;
mod encoding;

use std::sync::Arc;

use arrow_array::RecordBatch;
pub(super) use decoding::*;
pub(super) use encoding::*;
use futures::{Stream, TryStreamExt};

use crate::DucklakeResult;

pub(super) async fn decode_rows<R, S>(
    mut rows: S,
    schema: &crate::Schema,
) -> DucklakeResult<RecordBatch>
where
    R: DecodableRow,
    S: Stream<Item = sqlx::Result<R>> + Unpin,
{
    // Create a column builder for each column in the schema
    let mut builders: Vec<Box<dyn ArrayAppender<R::Decoder>>> = schema
        .columns
        .values()
        .map(decoding::make_array_appender::<R::Decoder>)
        .collect::<DucklakeResult<_>>()?;

    // Iterate over the rows and extract via the builders
    while let Some(row) = rows.try_next().await? {
        for (name, a) in schema.columns.keys().zip(builders.iter_mut()) {
            a.append(&row, name)?;
        }
    }

    // Finalize all builders and create the record batch
    let arrays = builders.iter_mut().map(|a| a.finish()).collect();
    Ok(RecordBatch::try_new(Arc::new(schema.to_arrow()), arrays)?)
}

/// Encode a record batch whose columns are the columns of the provided schema, followed by
/// any number of system columns.
pub(super) fn encode_record_batch<A: EncodableArguments>(
    batch: &RecordBatch,
    schema: &crate::Schema,
) -> DucklakeResult<A> {
    // Create an extractor for each column in the batch
    let extractors: Vec<Box<dyn ArrayExtractor<A::Encoder>>> = batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns().iter())
        .map(|(field, array)| {
            let column = match schema.columns.get(field.name()) {
                Some(column) => column.clone(),
                None => crate::Column::try_from(field.as_ref())?,
            };
            encoding::make_column_encoder::<A::Encoder>(&column, array.clone())
        })
        .collect::<DucklakeResult<_>>()?;

    // Extract all data row-wise
    let mut args = A::default();
    for r in 0..batch.num_rows() {
        for ext in &extractors {
            ext.extract(&mut args, r)?;
        }
    }
    Ok(args)
}
