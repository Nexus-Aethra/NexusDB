use proc_macro::TokenStream;
use quote::{format_ident, quote};
use std::collections::HashSet;
use syn::ext::IdentExt;
use syn::{
    Attribute, Data, DeriveInput, Fields, Ident, LitStr, Token, Type, Visibility, parse_macro_input,
};

#[proc_macro_derive(Model, attributes(model))]
pub fn derive_model(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand(input) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

#[derive(Default)]
struct StructAttrs {
    table: Option<LitStr>,
}

#[derive(Default)]
struct FieldAttrs {
    primary_key: bool,
    unique: bool,
    auto_increment: bool,
}

struct FieldInfo {
    ident: Ident,
    ty: Type,
    visibility: Visibility,
    column: String,
    constant: Ident,
    primary_key: bool,
    unique: bool,
    auto_increment: bool,
}

fn expand(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    if !input.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            input.generics,
            "Model derive does not support generic structs",
        ));
    }
    let struct_attrs = parse_struct_attrs(&input.attrs)?;
    let table = struct_attrs
        .table
        .ok_or_else(|| syn::Error::new(input.ident.span(), r#"missing #[model(table = "...")]"#))?;
    if table.value().is_empty() {
        return Err(syn::Error::new_spanned(
            &table,
            "table name cannot be empty",
        ));
    }

    let Data::Struct(data) = input.data else {
        return Err(syn::Error::new_spanned(
            input.ident,
            "Model can only be derived for structs",
        ));
    };
    let Fields::Named(fields) = data.fields else {
        return Err(syn::Error::new_spanned(
            input.ident,
            "Model requires a struct with named fields",
        ));
    };
    if fields.named.is_empty() {
        return Err(syn::Error::new_spanned(
            input.ident,
            "Model requires at least one field",
        ));
    }

    let mut infos = Vec::new();
    let mut constant_names = HashSet::new();
    for field in fields.named {
        let attrs = parse_field_attrs(&field.attrs)?;
        let ident = field
            .ident
            .clone()
            .ok_or_else(|| syn::Error::new_spanned(&field, "Model requires named fields"))?;
        let column = ident.unraw().to_string();
        let constant = format_ident!("{}", column.to_ascii_uppercase());
        if !constant_names.insert(constant.to_string()) {
            return Err(syn::Error::new_spanned(
                ident,
                "fields must have distinct uppercase column constant names",
            ));
        }
        infos.push(FieldInfo {
            ident,
            ty: field.ty,
            visibility: field.vis,
            column,
            constant,
            primary_key: attrs.primary_key,
            unique: attrs.unique,
            auto_increment: attrs.auto_increment,
        });
    }

    let primary_keys: Vec<&FieldInfo> = infos.iter().filter(|field| field.primary_key).collect();
    if primary_keys.len() != 1 {
        return Err(syn::Error::new_spanned(
            input.ident,
            "Model requires exactly one #[model(primary_key)] field",
        ));
    }
    for field in &infos {
        if field.auto_increment && !field.primary_key {
            return Err(syn::Error::new_spanned(
                &field.ident,
                "auto_increment is only valid on the primary key",
            ));
        }
    }

    let model_ident = input.ident;
    let active_ident = format_ident!("{}ActiveModel", model_ident);
    let visibility = input.vis;
    let primary_key = &primary_keys[0].column;

    let column_literals: Vec<LitStr> = infos
        .iter()
        .map(|field| LitStr::new(&field.column, field.ident.span()))
        .collect();
    let unique_literals: Vec<LitStr> = infos
        .iter()
        .filter(|field| field.unique)
        .map(|field| LitStr::new(&field.column, field.ident.span()))
        .collect();
    let auto_increment_literals: Vec<LitStr> = infos
        .iter()
        .filter(|field| field.auto_increment)
        .map(|field| LitStr::new(&field.column, field.ident.span()))
        .collect();

    let constants = infos.iter().map(|field| {
        let constant = &field.constant;
        let ty = &field.ty;
        let column = LitStr::new(&field.column, field.ident.span());
        quote! {
            pub const #constant: ::nexusdb::orm::Column<#ty> =
                ::nexusdb::orm::Column::new(#column);
        }
    });
    let active_fields = infos.iter().map(|field| {
        let ident = &field.ident;
        let ty = &field.ty;
        let visibility = &field.visibility;
        quote! { #visibility #ident: ::nexusdb::orm::FieldState<#ty> }
    });
    let field_idents = infos.iter().map(|field| &field.ident);
    let from_assignments = infos.iter().map(|field| {
        let ident = &field.ident;
        quote! { #ident: ::nexusdb::orm::FieldState::Set(model.#ident) }
    });
    let field_entries = infos.iter().map(|field| {
        let ident = &field.ident;
        let column = LitStr::new(&field.column, field.ident.span());
        quote! { (#column, ::nexusdb::orm::FieldState::to_sql_value(&self.#ident)) }
    });

    Ok(quote! {
        impl #model_ident {
            #(#constants)*
        }

        #[derive(Debug, Clone, PartialEq)]
        #visibility struct #active_ident {
            #(#active_fields,)*
        }

        impl ::core::default::Default for #active_ident {
            fn default() -> Self {
                Self {
                    #(#field_idents: ::nexusdb::orm::FieldState::NotSet,)*
                }
            }
        }

        impl ::core::convert::From<#model_ident> for #active_ident {
            fn from(model: #model_ident) -> Self {
                Self {
                    #(#from_assignments,)*
                }
            }
        }

        impl ::nexusdb::orm::ToActiveModel for #model_ident {
            type Model = #model_ident;
            type ActiveModel = #active_ident;

            fn into_active(self) -> Self::ActiveModel {
                self.into()
            }
        }

        impl ::nexusdb::orm::ActiveModel for #active_ident {
            type Model = #model_ident;

            const AUTO_INCREMENT_COLUMNS: &'static [&'static str] = &[#(#auto_increment_literals),*];

            fn fields(&self) -> ::std::vec::Vec<(&'static str, ::nexusdb::orm::FieldState<::nexusdb::orm::SqlValue>)> {
                ::std::vec![#(#field_entries),*]
            }
        }

        impl ::nexusdb::orm::Model for #model_ident {
            type ActiveModel = #active_ident;

            const TABLE: &'static str = #table;
            const PRIMARY_KEY: &'static str = #primary_key;
            const COLUMNS: &'static [&'static str] = &[#(#column_literals),*];
            const UNIQUE_COLUMNS: &'static [&'static str] = &[#(#unique_literals),*];
        }
    })
}

fn parse_struct_attrs(attrs: &[Attribute]) -> syn::Result<StructAttrs> {
    let mut result = StructAttrs::default();
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("model")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("table") {
                let table: LitStr = meta.value()?.parse()?;
                if result.table.is_some() {
                    return Err(meta.error("duplicate model table attribute"));
                }
                result.table = Some(table);
                Ok(())
            } else {
                Err(meta.error(r#"only model(table = "...") is supported on structs"#))
            }
        })?;
    }
    Ok(result)
}

fn parse_field_attrs(attrs: &[Attribute]) -> syn::Result<FieldAttrs> {
    let mut result = FieldAttrs::default();
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("model")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("primary_key") {
                set_flag(&meta, &mut result.primary_key)
            } else if meta.path.is_ident("unique") {
                set_flag(&meta, &mut result.unique)
            } else if meta.path.is_ident("auto_increment") {
                set_flag(&meta, &mut result.auto_increment)
            } else if meta.path.is_ident("table") {
                Err(meta.error(r#"model(table = "...") is only supported on structs"#))
            } else {
                Err(meta.error("unknown model field attribute"))
            }
        })?;
    }
    Ok(result)
}

fn set_flag(meta: &syn::meta::ParseNestedMeta, slot: &mut bool) -> syn::Result<()> {
    if *slot {
        return Err(meta.error("duplicate model field attribute"));
    }
    if meta.input.peek(Token![=]) || meta.input.peek(syn::token::Paren) {
        return Err(meta.error("model field flags do not take values"));
    }
    *slot = true;
    Ok(())
}
