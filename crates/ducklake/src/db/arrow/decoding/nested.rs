use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, builder as arrow_builder};
use indexmap::IndexMap;

use super::{ArrayAppender, TypeDecoder, factory};
use crate::spec::literals::{Element, Literal};
use crate::{Column, DucklakeResult};

/* -------------------------------------------- LIST ------------------------------------------- */

pub(super) struct LargeListArrayAppender<D: TypeDecoder> {
    builder: arrow_builder::LargeListBuilder<ColumnArrayBuilder<D>>,
}

impl<D: TypeDecoder> LargeListArrayAppender<D> {
    pub(super) fn new(inner: &Column) -> DucklakeResult<Self> {
        let inner_builder = ColumnArrayBuilder::new(factory::make_array_appender::<D>(inner)?);
        let builder = Self {
            builder: arrow_builder::LargeListBuilder::new(inner_builder)
                .with_field(Arc::new(inner.to_arrow_field())),
        };
        Ok(builder)
    }
}

impl<D: TypeDecoder> ArrayAppender<D> for LargeListArrayAppender<D> {
    fn append(&mut self, row: &D::Row, name: &str) -> DucklakeResult<()> {
        if let Some(text) = D::decode_text(row, name)? {
            self.append_text(text)?;
        } else {
            self.append_null();
        }
        Ok(())
    }

    fn append_text(&mut self, text: &str) -> DucklakeResult<()> {
        for elem in Vec::<Element>::parse(text)? {
            self.builder.values().append_element(elem.as_deref())?;
        }
        self.builder.append(true);
        Ok(())
    }

    fn append_null(&mut self) {
        self.builder.append_null();
    }

    fn finish(&mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }
}

/* ------------------------------------------- STRUCT ------------------------------------------ */

pub(super) struct StructArrayAppender<D: TypeDecoder> {
    builder: arrow_builder::StructBuilder,
    field_indices: HashMap<String, usize>,
    _marker: std::marker::PhantomData<D>,
}

impl<D: TypeDecoder> StructArrayAppender<D> {
    pub(super) fn new(fields: &[Column]) -> DucklakeResult<Self> {
        let field_indices = fields
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name.clone(), i))
            .collect();
        let inner_builders = fields
            .iter()
            .map(|f| {
                factory::make_array_appender::<D>(f)
                    .map(ColumnArrayBuilder::new)
                    .map(|arr| Box::new(arr) as Box<dyn arrow_builder::ArrayBuilder>)
            })
            .collect::<DucklakeResult<_>>()?;
        let arrow_fields = fields
            .iter()
            .map(Column::to_arrow_field)
            .collect::<Vec<_>>();
        let builder = Self {
            builder: arrow_builder::StructBuilder::new(arrow_fields, inner_builders),
            field_indices,
            _marker: std::marker::PhantomData,
        };
        Ok(builder)
    }
}

impl<D: TypeDecoder> ArrayAppender<D> for StructArrayAppender<D> {
    fn append(&mut self, row: &D::Row, name: &str) -> DucklakeResult<()> {
        if let Some(text) = D::decode_text(row, name)? {
            self.append_text(text)?;
        } else {
            self.append_null();
        }
        Ok(())
    }

    fn append_text(&mut self, text: &str) -> DucklakeResult<()> {
        for (field_name, value) in IndexMap::<String, Element>::parse(text)? {
            self.builder
                .field_builder::<ColumnArrayBuilder<D>>(
                    self.field_indices.get(&field_name).copied().unwrap(),
                )
                .unwrap()
                .append_element(value.as_deref())?;
        }
        self.builder.append(true);
        Ok(())
    }

    fn append_null(&mut self) {
        self.builder.field_builders_mut().iter_mut().for_each(|b| {
            b.as_any_mut()
                .downcast_mut::<ColumnArrayBuilder<D>>()
                .unwrap()
                .append_null()
        });
        self.builder.append_null();
    }

    fn finish(&mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }
}

/* -------------------------------------------- MAP -------------------------------------------- */

pub(super) struct MapArrayAppender<D: TypeDecoder> {
    builder: arrow_builder::MapBuilder<ColumnArrayBuilder<D>, ColumnArrayBuilder<D>>,
}

impl<D: TypeDecoder> MapArrayAppender<D> {
    pub(super) fn new(map: &Column, key: &Column, value: &Column) -> DucklakeResult<Self> {
        let arrow_schema::DataType::Map(entries_field, _) =
            map.to_arrow_field().data_type().clone()
        else {
            unreachable!("maps are represented as Arrow maps")
        };
        let arrow_schema::DataType::Struct(entry_fields) = entries_field.data_type() else {
            unreachable!("map entries are represented as Arrow structs")
        };
        // NOTE: Arrow map keys must not be nullable, i.e. the key field differs from the field of
        //  the key column.
        let key_field = entry_fields[0].clone();
        let value_field = entry_fields[1].clone();
        let field_names = arrow_builder::MapFieldNames {
            entry: entries_field.name().clone(),
            key: key_field.name().clone(),
            value: value_field.name().clone(),
        };
        let keys = ColumnArrayBuilder::new(factory::make_array_appender::<D>(key)?);
        let values = ColumnArrayBuilder::new(factory::make_array_appender::<D>(value)?);
        let builder = arrow_builder::MapBuilder::new(Some(field_names), keys, values)
            .with_keys_field(key_field)
            .with_values_field(value_field);
        Ok(Self { builder })
    }
}

impl<D: TypeDecoder> ArrayAppender<D> for MapArrayAppender<D> {
    fn append(&mut self, row: &D::Row, name: &str) -> DucklakeResult<()> {
        if let Some(text) = D::decode_text(row, name)? {
            self.append_text(text)?;
        } else {
            self.append_null();
        }
        Ok(())
    }

    fn append_text(&mut self, text: &str) -> DucklakeResult<()> {
        for (key, value) in Vec::<(Element, Element)>::parse(text)? {
            let (keys, values) = self.builder.entries();
            keys.append_element(key.as_deref())?;
            values.append_element(value.as_deref())?;
        }
        self.builder.append(true)?;
        Ok(())
    }

    fn append_null(&mut self) {
        self.builder.append(false).unwrap();
    }

    fn finish(&mut self) -> ArrayRef {
        Arc::new(self.builder.finish())
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                         COLUMN BUILDER                                        */
/* --------------------------------------------------------------------------------------------- */

/// Adapter that lets `Box<dyn ArrayAppender<D>>` be used as the values builder
/// of a nested Arrow builder.
struct ColumnArrayBuilder<D: TypeDecoder> {
    inner: Box<dyn ArrayAppender<D>>,
    len: usize,
}

impl<D: TypeDecoder> ColumnArrayBuilder<D> {
    fn new(inner: Box<dyn ArrayAppender<D>>) -> Self {
        Self { inner, len: 0 }
    }

    fn append_element(&mut self, element: Option<&str>) -> DucklakeResult<()> {
        match element {
            Some(text) => self.inner.append_text(text)?,
            None => self.inner.append_null(),
        }
        self.len += 1;
        Ok(())
    }

    fn append_null(&mut self) {
        self.inner.append_null();
        self.len += 1;
    }
}

impl<D: TypeDecoder> arrow_builder::ArrayBuilder for ColumnArrayBuilder<D> {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn into_box_any(self: Box<Self>) -> Box<dyn std::any::Any> {
        self
    }

    fn len(&self) -> usize {
        self.len
    }

    fn finish(&mut self) -> ArrayRef {
        self.len = 0;
        self.inner.finish()
    }

    fn finish_cloned(&self) -> ArrayRef {
        unimplemented!()
    }
}
