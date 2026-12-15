use std::collections::HashMap;
use std::ops::Deref;

use super::TryIntoRef;
use crate::catalog::{ArenaIdx, Catalog, CatalogView, ViewRef};
use crate::{DucklakeError, DucklakeResult};

pub(crate) struct ViewView<'a, C = &'a Catalog> {
    pub(super) catalog: C,
    pub(super) arena_idx: ArenaIdx,
    _marker: std::marker::PhantomData<&'a ()>,
}

pub(crate) type ViewViewMut<'a> = ViewView<'a, &'a mut Catalog>;

/* --------------------------------------------------------------------------------------------- */
/*                                              INIT                                             */
/* --------------------------------------------------------------------------------------------- */

impl<'a, C: Deref<Target = Catalog>> ViewView<'a, C> {
    pub(super) fn new(catalog: C, view_ref: ViewRef) -> Self {
        Self {
            catalog,
            arena_idx: view_ref.0,
            _marker: std::marker::PhantomData,
        }
    }
}

impl Catalog {
    pub(crate) fn view<R: TryIntoRef<ViewRef>>(
        &self,
        view_ref: R,
    ) -> Result<ViewView<'_>, R::Error> {
        let view_ref = view_ref.try_into_ref(self)?;
        Ok(ViewView::new(self, view_ref))
    }

    pub(crate) fn view_mut<R: TryIntoRef<ViewRef>>(
        &mut self,
        view_ref: R,
    ) -> Result<ViewViewMut<'_>, R::Error> {
        let view_ref = view_ref.try_into_ref(self)?;
        Ok(ViewViewMut::new(self, view_ref))
    }
}

/* ------------------------------------------ INTO REF ----------------------------------------- */

impl TryIntoRef<ViewRef> for &crate::QualifiedName {
    type Error = DucklakeError;

    fn try_into_ref(self, catalog: &Catalog) -> Result<ViewRef, Self::Error> {
        let idx = *catalog
            .schema(self.parent())?
            .inner()
            .views
            .get(self.name())
            .ok_or_else(|| DucklakeError::view_not_found(self))?;
        Ok(idx.into())
    }
}

impl TryIntoRef<ViewRef> for i64 {
    type Error = DucklakeError;

    fn try_into_ref(self, catalog: &Catalog) -> Result<ViewRef, Self::Error> {
        let idx = catalog
            .view_arena
            .map_id(self)
            .ok_or(DucklakeError::EntityNotFound { id: self })?;
        Ok(idx.into())
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                          READ & WRITE                                         */
/* --------------------------------------------------------------------------------------------- */

impl<'a, C: Deref<Target = Catalog>> ViewView<'a, C> {
    pub(in crate::catalog) fn inner(&self) -> &CatalogView {
        self.catalog.view_by_idx(self.arena_idx)
    }
}

impl<'a> ViewViewMut<'a> {
    pub(in crate::catalog) fn inner_mut(&mut self) -> &mut CatalogView {
        self.catalog.view_by_idx_mut(self.arena_idx)
    }

    pub(crate) fn parent_schema_mut(&mut self) -> super::schema::SchemaViewMut<'_> {
        let schema_view = self.catalog.schema(self.name().parent()).unwrap();
        self.catalog.schema_mut(schema_view.ref_()).unwrap()
    }
}

impl Catalog {
    pub(super) fn view_by_idx(&self, arena_idx: ArenaIdx) -> &CatalogView {
        self.view_arena.get(arena_idx)
    }

    pub(super) fn view_by_idx_mut(&mut self, arena_idx: ArenaIdx) -> &mut CatalogView {
        self.view_arena.get_mut(arena_idx)
    }
}

/* ----------------------------------------- ACCESSORS ----------------------------------------- */

impl<'a, C: Deref<Target = Catalog>> ViewView<'a, C> {
    pub(crate) fn ref_(&self) -> ViewRef {
        self.arena_idx.into()
    }

    pub(crate) fn id(&self) -> Option<i64> {
        self.inner().id
    }

    pub(crate) fn name(&self) -> &crate::QualifiedName {
        &self.inner().name
    }

    pub(crate) fn sql(&self) -> &str {
        &self.inner().sql
    }

    pub(crate) fn dialect(&self) -> &str {
        &self.inner().dialect
    }

    pub(crate) fn column_aliases(&self) -> Option<Vec<String>> {
        self.inner().column_aliases.clone()
    }

    pub(crate) fn tags(&self) -> crate::Tags {
        self.inner().tags.clone()
    }

    pub(crate) fn column_tags(&self) -> HashMap<String, crate::Tags> {
        self.inner().column_tags.clone()
    }
}

/* ------------------------------------------ MUTATION ----------------------------------------- */

impl<'a> ViewViewMut<'a> {
    pub(crate) fn resolve_id(&mut self, id: i64) {
        let view = self.inner_mut();
        match view.id {
            None => {
                view.id = Some(id);
                self.catalog.view_arena.register_id(self.arena_idx, id);
            }
            _ => panic!("view ID must not be overwritten"),
        }
    }

    /// Add a tag to the column with the provided name, overwriting any existing tag with the same
    /// key. Returns the name of the column under which the tag is stored.
    pub(crate) fn add_column_tag(&mut self, column: &str, tag: crate::Tag) -> String {
        let column = self.column_tag_name(column);
        let tags = self
            .inner_mut()
            .column_tags
            .entry(column.clone())
            .or_default();
        super::upsert_tag(tags, tag);
        column
    }

    /// Remove the tag with the provided key from the column with the provided name.
    /// Returns the name of the column from which the tag was removed.
    pub(crate) fn remove_column_tag(&mut self, column: &str, key: &str) -> DucklakeResult<String> {
        let column = self.column_tag_name(column);
        let column_tags = &mut self.inner_mut().column_tags;
        let Some(tags) = column_tags.get_mut(&column) else {
            return Err(DucklakeError::NotFound {
                entity: "tag",
                name: key.to_string(),
            });
        };
        super::remove_tag(tags, key)?;
        if tags.is_empty() {
            column_tags.remove(&column);
        }
        Ok(column)
    }

    /// The name under which tags of the column with the provided name are stored. Like in DuckDB,
    /// column names are case-insensitive.
    fn column_tag_name(&self, column: &str) -> String {
        self.inner()
            .column_tags
            .keys()
            .find(|name| name.eq_ignore_ascii_case(column))
            .cloned()
            .unwrap_or_else(|| column.to_string())
    }

    /// Delete the view.
    pub(crate) fn delete(&mut self) {
        let view = self.inner_mut();
        let name = view.name.name().to_string();
        self.parent_schema_mut().inner_mut().views.remove(&name);
    }
}
