use nexusdb_orm_derive::Model;

#[derive(Model)]
#[model(table = "users")]
struct MissingPrimaryKey {
    id: i64,
}

fn main() {}
