use heck::{ToSnakeCase, ToUpperCamelCase};
use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::parse::Parser;

pub(crate) fn ducklake_table_impl(args: TokenStream, input: TokenStream) -> TokenStream {
    let args = match parse_args(args.into()) {
        Ok(args) => args,
        Err(error) => return error.into_compile_error().into(),
    };
    let mut ast = syn::parse_macro_input!(input as syn::DeriveInput);
    let ducklake_table = ducklake_table_blocks(&mut ast, args);
    let result = quote! {
        #[derive(sqlx::FromRow, Debug, Clone)]
        #ast
        #ducklake_table
    };
    result.into()
}

#[derive(Default)]
struct Args {
    table_name: Option<String>,
    since: Option<proc_macro2::TokenStream>,
}

fn parse_args(args: proc_macro2::TokenStream) -> syn::Result<Args> {
    let mut result = Args::default();
    syn::meta::parser(|meta| {
        if meta.path.is_ident("table_name") {
            if result.table_name.is_some() {
                return Err(meta.error("duplicate `table_name`"));
            }
            result.table_name = Some(meta.value()?.parse::<syn::LitStr>()?.value());
            Ok(())
        } else if meta.path.is_ident("since") {
            if result.since.is_some() {
                return Err(meta.error("duplicate `since`"));
            }
            result.since = Some(spec_version(&meta.value()?.parse::<syn::LitStr>()?)?);
            Ok(())
        } else {
            Err(meta.error("expected `table_name = \"...\"` or `since = \"...\"`"))
        }
    })
    .parse2(args)?;
    Ok(result)
}

/// Translate a version literal such as `"1.1"` into the matching `SpecVersion` variant.
fn spec_version(literal: &syn::LitStr) -> syn::Result<proc_macro2::TokenStream> {
    let value = literal.value();
    let error = || {
        syn::Error::new(
            literal.span(),
            "expected a version of the form `major.minor`",
        )
    };
    let (major, minor) = value.split_once('.').ok_or_else(error)?;
    // NOTE: Only canonical decimal numbers are accepted such that the literal matches the version's
    //  string representation (e.g. `+1.0` or `1.00` must not be accepted).
    let is_component = |s: &str| {
        !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) && (s == "0" || !s.starts_with('0'))
    };
    if !is_component(major) || !is_component(minor) {
        return Err(error());
    }
    let major = major.parse::<u32>().map_err(|_| error())?;
    let minor = minor.parse::<u32>().map_err(|_| error())?;
    let variant = format_ident!("V{}_{}", major, minor);
    Ok(quote! { crate::spec::SpecVersion::#variant })
}

fn initial_spec_version() -> proc_macro2::TokenStream {
    quote! { crate::spec::SpecVersion::V0_1 }
}

fn ducklake_table_blocks(ast: &mut syn::DeriveInput, args: Args) -> proc_macro2::TokenStream {
    let visibility = &ast.vis;
    let camel_name = &ast.ident;
    let snake_name_str = camel_name.to_string().to_snake_case();
    let snake_name = format_ident!("{}", snake_name_str);
    let table_name = args.table_name.unwrap_or(snake_name_str);
    let table_since = args.since.unwrap_or_else(initial_spec_version);

    let fields: Vec<_> = match &mut ast.data {
        syn::Data::Struct(s) => match &mut s.fields {
            syn::Fields::Named(nf) => nf.named.iter_mut().map(Field::parse).collect(),
            _ => panic!("#[ducklake_table] only allows named struct fields."),
        },
        _ => panic!("#[ducklake_table] can only be used on structs."),
    };
    let fields: Vec<_> = match fields.into_iter().collect::<syn::Result<_>>() {
        Ok(fields) => fields,
        Err(error) => return error.into_compile_error(),
    };

    let enum_name = quote! { #snake_name::Column };
    let column_defs = fields.iter().map(|f| f.to_column_def(&enum_name));
    let column_since: Vec<_> = fields.iter().map(|f| &f.since).collect();

    let column_snake_names: Vec<_> = fields.iter().map(|f| f.snake_name).collect();
    let column_camel_names: Vec<_> = fields.iter().map(|f| &f.camel_name).collect();
    let column_names: Vec<_> = column_snake_names
        .iter()
        .map(|name| name.to_string().trim_start_matches("r#").to_owned())
        .collect();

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
            }
        }

        impl sea_query_ext::EntityColumn for #snake_name::Column {
            fn since(self) -> crate::spec::SpecVersion {
                match self {
                    #(#snake_name::Column::#column_camel_names => #column_since,)*
                }
            }
        }

        impl sea_query_ext::CreatableEntity for #camel_name {
            const SINCE: crate::spec::SpecVersion = #table_since;

            fn create_table(
                dialect: crate::db::Dialect,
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

        impl sea_query_ext::InsertableEntity for #camel_name {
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
    is_nullable: bool,
    is_primary_key: bool,
    column_type: proc_macro2::TokenStream,
    since: proc_macro2::TokenStream,
}

impl<'a> Field<'a> {
    fn parse(field: &'a mut syn::Field) -> syn::Result<Self> {
        let ident = field.ident.as_ref().unwrap();

        let str_ident = ident.to_string();
        let camel_name = format_ident!(
            "{}",
            str_ident
                .strip_prefix("r#")
                .unwrap_or(&str_ident)
                .to_upper_camel_case()
        );

        let field_type = &field.ty;
        let ty_str = quote! { #field_type }.to_string().replace(' ', "");
        let is_option = ty_str.starts_with("Option<");
        let ty_str = if is_option {
            &ty_str[7..(ty_str.len() - 1)]
        } else {
            &ty_str
        };
        // NOTE: Strings are unbounded by default which some databases (e.g. MySQL) do not permit
        //  for columns that are part of a key. Such columns must set `#[max_length = ...]`.
        let max_length = field.attrs.iter().find_map(|attr| {
            if !attr.path().is_ident("max_length") {
                return None;
            }
            match &attr.meta {
                syn::Meta::NameValue(syn::MetaNameValue {
                    value:
                        syn::Expr::Lit(syn::ExprLit {
                            lit: syn::Lit::Int(literal),
                            ..
                        }),
                    ..
                }) => Some(
                    literal
                        .base10_parse::<u32>()
                        .expect("#[max_length] must be a positive integer."),
                ),
                _ => panic!("#[max_length] must be of the form `#[max_length = ...]`."),
            }
        });

        let column_type = match ty_str {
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
            _ => panic!("#[ducklake_table] does not support dtype {}", ty_str),
        };

        let is_primary_key = field
            .attrs
            .iter()
            .any(|attr| attr.path().is_ident("primary_key"));
        let is_not_null = field
            .attrs
            .iter()
            .any(|attr| attr.path().is_ident("not_null"));
        // NOTE: Fields that were added in a later version of the specification do not exist in
        //  catalogs of earlier versions. They must therefore be optional such that they can be
        //  decoded as `None` when they are missing.
        let since = field
            .attrs
            .iter()
            .find(|attr| attr.path().is_ident("since"))
            .map(|attr| match &attr.meta {
                syn::Meta::NameValue(syn::MetaNameValue {
                    value:
                        syn::Expr::Lit(syn::ExprLit {
                            lit: syn::Lit::Str(literal),
                            ..
                        }),
                    ..
                }) => spec_version(literal),
                _ => Err(syn::Error::new_spanned(
                    attr,
                    "#[since] must be of the form `#[since = \"major.minor\"]`",
                )),
            })
            .transpose();
        // NOTE: Attributes must be removed before returning any error as the struct is emitted
        //  regardless and the compiler would otherwise report them as unknown attributes.
        field.attrs.clear();
        let since = since?;
        if since.is_some() && !is_option {
            return Err(syn::Error::new_spanned(
                &field.ty,
                "fields marked with #[since] must be optional",
            ));
        }
        if since.is_some() {
            field.attrs.push(syn::parse_quote! { #[sqlx(default)] });
        }

        Ok(Field {
            snake_name: ident,
            camel_name,
            is_primary_key,
            // NOTE: Unless tagged explicitly with `#[not_null]`, fields in DuckLake are nullable
            //  by default even if client libraries ensure that no NULL values are written.
            is_nullable: !is_not_null,
            column_type,
            since: since.unwrap_or_else(initial_spec_version),
        })
    }

    fn to_column_def(&self, enum_name: &proc_macro2::TokenStream) -> proc_macro2::TokenStream {
        let camel_name = &self.camel_name;
        let column_type = &self.column_type;
        let is_nullable = if !self.is_nullable {
            quote! { .not_null() }
        } else {
            quote! {}
        };
        let is_primary_key = if self.is_primary_key {
            quote! { .primary_key() }
        } else {
            quote! {}
        };
        quote! {
            sea_query::ColumnDef::new_with_type(
                #enum_name::#camel_name,
                #column_type
            )
            #is_nullable
            #is_primary_key
        }
    }
}
