use nexusdb_orm_derive::Model;

#[derive(Model)]
#[model(table = "users")]
struct DuplicatePrimaryKey {
    #[model(primary_key)]
    id: i64,
    #[model(primary_key)]
    alternate_id: i64,
}

fn main() {}
