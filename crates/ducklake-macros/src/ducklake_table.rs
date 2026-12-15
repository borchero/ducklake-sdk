use heck::{ToSnakeCase, ToUpperCamelCase};
use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::parse::Parser;

pub(crate) fn ducklake_table_impl(args: TokenStream, input: TokenStream) -> TokenStream {
    let args = parse_args(args.into());
    let mut ast = syn::parse_macro_input!(input as syn::DeriveInput);
    let ducklake_table = ducklake_table_blocks(&mut ast, args);
    quote! {
        #[derive(sqlx::FromRow, Debug, Clone)]
        #ast
        #ducklake_table
    }
    .into()
}

#[derive(Default)]
struct Args {
    table_name: Option<String>,
    since: Option<proc_macro2::TokenStream>,
}

fn parse_args(args: proc_macro2::TokenStream) -> Args {
    let mut result = Args::default();
    syn::meta::parser(|meta| {
        let value = meta.value()?.parse::<syn::LitStr>()?.value();
        if meta.path.is_ident("table_name") {
            result.table_name = Some(value);
        } else if meta.path.is_ident("since") {
            result.since = Some(spec_version(&value));
        } else {
            return Err(meta.error("unknown argument"));
        }
        Ok(())
    })
    .parse2(args)
    .unwrap();
    result
}

/// Translate a version such as `"1.1"` into the matching `SpecVersion` variant.
fn spec_version(version: &str) -> proc_macro2::TokenStream {
    let variant = format_ident!("V{}", version.replace('.', "_"));
    quote! { crate::spec::SpecVersion::#variant }
}

/// The literal value of the attribute `#[name = ...]`, if present.
fn attr_value(attrs: &[syn::Attribute], name: &str) -> Option<syn::Lit> {
    let attr = attrs.iter().find(|attr| attr.path().is_ident(name))?;
    match &attr.meta.require_name_value().unwrap().value {
        syn::Expr::Lit(expr) => Some(expr.lit.clone()),
        _ => panic!("invalid #[{name}]"),
    }
}

fn ducklake_table_blocks(ast: &mut syn::DeriveInput, args: Args) -> proc_macro2::TokenStream {
    let visibility = &ast.vis;
    let camel_name = &ast.ident;
    let snake_name_str = camel_name.to_string().to_snake_case();
    let snake_name = format_ident!("{}", snake_name_str);
    let table_name = args.table_name.unwrap_or(snake_name_str);
    let table_since = args.since.unwrap_or_else(|| spec_version("1.0"));

    let syn::Data::Struct(syn::DataStruct {
        fields: syn::Fields::Named(fields),
        ..
    }) = &mut ast.data
    else {
        panic!("#[ducklake_table] requires a struct with named fields");
    };
    let fields: Vec<_> = fields.named.iter_mut().map(Field::parse).collect();

    let enum_name = quote! { #snake_name::Column };
    let column_defs = fields.iter().map(|f| f.to_column_def(&enum_name));
    let column_since: Vec<_> = fields.iter().map(|f| &f.since).collect();
    let column_snake_names: Vec<_> = fields.iter().map(|f| f.snake_name).collect();
    let column_camel_names: Vec<_> = fields.iter().map(|f| &f.camel_name).collect();
    let column_names: Vec<_> = fields.iter().map(|f| &f.name).collect();

    quote! {
        #visibility mod #snake_name {
            #[derive(sea_query::Iden)]
            #[iden = #table_name]
            #visibility struct Table;

            #[derive(sea_query::Iden, strum::EnumIter, Clone, Copy, PartialEq, Eq)]
            #visibility enum Column {
                #(#column_camel_names,)*
            }

            impl Column {
                #visibility fn col(self) -> sea_query::Expr {
                    sea_query::Expr::col(self)
                }

                /// The version of the specification which introduced the column.
                pub(crate) fn since(self) -> crate::spec::SpecVersion {
                    match self {
                        #(Self::#column_camel_names => #column_since,)*
                    }
                }
            }
        }

        impl #camel_name {
            /// The version of the specification which introduced the entity.
            pub(crate) const SINCE: crate::spec::SpecVersion = #table_since;
        }

        // NOTE: The inherent items take precedence over the items of the traits, i.e. the trait
        //  implementations below delegate to them.
        impl crate::store::entity::EntityColumn for #snake_name::Column {
            fn since(self) -> crate::spec::SpecVersion {
                Self::since(self)
            }
        }

        impl crate::store::entity::CreatableEntity for #camel_name {
            const SINCE: crate::spec::SpecVersion = Self::SINCE;

            fn create_table(
                dialect: crate::store::entity::Dialect,
                version: crate::spec::SpecVersion,
            ) -> sea_query::TableCreateStatement {
                let mut statement = sea_query::Table::create();
                statement.table(#snake_name::Table);
                #(
                    if #column_since <= version {
                        statement.col(#column_defs);
                    }
                )*
                statement
            }
        }

        impl crate::store::entity::InsertableEntity for #camel_name {
            const TABLE: &'static str = #table_name;
            const COLUMNS: &'static [(&'static str, crate::spec::SpecVersion)] =
                &[#((#column_names, #column_since),)*];

            fn into_values(self) -> Vec<sea_query::Value> {
                vec![#(self.#column_snake_names.into(),)*]
            }
        }
    }
}

struct Field<'a> {
    snake_name: &'a proc_macro2::Ident,
    camel_name: proc_macro2::Ident,
    name: String,
    is_not_null: bool,
    is_primary_key: bool,
    column_type: proc_macro2::TokenStream,
    since: proc_macro2::TokenStream,
}

impl<'a> Field<'a> {
    fn parse(field: &'a mut syn::Field) -> Self {
        let ident = field.ident.as_ref().unwrap();
        let name = ident.to_string().trim_start_matches("r#").to_owned();
        let camel_name = format_ident!("{}", name.to_upper_camel_case());

        let field_type = &field.ty;
        let ty_str = quote! { #field_type }.to_string().replace(' ', "");
        let inner_ty_str = ty_str
            .strip_prefix("Option<")
            .and_then(|s| s.strip_suffix('>'));
        let is_option = inner_ty_str.is_some();

        // NOTE: Strings are unbounded by default which some databases (e.g. MySQL) do not permit
        //  for columns that are part of a key. Such columns must set `#[max_length = ...]`.
        let max_length = attr_value(&field.attrs, "max_length").map(|lit| match lit {
            syn::Lit::Int(lit) => lit.base10_parse::<u32>().unwrap(),
            _ => panic!("invalid #[max_length]"),
        });
        let column_type = match inner_ty_str.unwrap_or(&ty_str) {
            "String" => match max_length {
                Some(length) => quote! {
                    sea_query::ColumnType::String(sea_query::StringLen::N(#length))
                },
                None => quote! { dialect.column_type_string() },
            },
            "i64" => quote! { dialect.column_type_i64() },
            "bool" => quote! { dialect.column_type_bool() },
            "DateTime<Utc>" | "UtcDateTime" => {
                quote! { dialect.column_type_date_time_with_time_zone() }
            }
            "Uuid" | "UuidText" => quote! { dialect.column_type_uuid() },
            ty => panic!("#[ducklake_table] does not support dtype {ty}"),
        };

        let has_attr = |name: &str| field.attrs.iter().any(|attr| attr.path().is_ident(name));
        let is_primary_key = has_attr("primary_key");
        // NOTE: Unless tagged explicitly with `#[not_null]`, fields in DuckLake are nullable by
        //  default even if client libraries ensure that no NULL values are written.
        let is_not_null = has_attr("not_null");
        let since = attr_value(&field.attrs, "since").map(|lit| match lit {
            syn::Lit::Str(lit) => spec_version(&lit.value()),
            _ => panic!("invalid #[since]"),
        });

        field.attrs.clear();
        // NOTE: Fields that were added in a later version of the specification do not exist in
        //  catalogs of earlier versions. They must therefore be optional such that they can be
        //  decoded as `None` when they are missing.
        if since.is_some() {
            assert!(is_option, "fields marked with #[since] must be optional");
            field.attrs.push(syn::parse_quote! { #[sqlx(default)] });
        }

        Field {
            snake_name: ident,
            camel_name,
            name,
            is_not_null,
            is_primary_key,
            column_type,
            since: since.unwrap_or_else(|| spec_version("1.0")),
        }
    }

    fn to_column_def(&self, enum_name: &proc_macro2::TokenStream) -> proc_macro2::TokenStream {
        let camel_name = &self.camel_name;
        let column_type = &self.column_type;
        let not_null = self.is_not_null.then(|| quote! { .not_null() });
        let primary_key = self.is_primary_key.then(|| quote! { .primary_key() });
        quote! {
            sea_query::ColumnDef::new_with_type(#enum_name::#camel_name, #column_type)
            #not_null
            #primary_key
        }
    }
}
