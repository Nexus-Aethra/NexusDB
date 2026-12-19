use nexusdb_orm_derive::Model;

#[derive(Model)]
#[model(table = "users")]
struct InvalidAutoIncrement {
    #[model(primary_key)]
    id: i64,
    #[model(auto_increment)]
    sequence: i64,
}

fn main() {}
