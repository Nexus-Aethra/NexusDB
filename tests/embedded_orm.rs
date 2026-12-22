use nexusdb::orm::{
    ActiveModel, Column, Condition, FieldState, FromRow, Model, QueryBuilder, Row, SqlError,
    SqlSession, SqlValue, ToActiveModel, raw_execute, raw_query, raw_query_one, raw_query_opt,
    transaction,
};

mod common;

use common::open_sql_fixture;

#[derive(Debug, Clone, PartialEq, Model)]
#[model(table = "orm_users")]
struct OrmUser {
    #[model(primary_key)]
    id: i64,
    name: String,
    nickname: Option<String>,
    active: bool,
    score: Option<f64>,
}

impl FromRow for OrmUser {
    fn from_row(row: &Row) -> Result<Self, SqlError> {
        Ok(Self {
            id: row.get("id")?,
            name: row.get("name")?,
            nickname: row.get("nickname")?,
            active: row.get("active")?,
            score: row.get("score")?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Model)]
#[model(table = "auto_users")]
struct AutoUser {
    #[model(primary_key, auto_increment)]
    id: i64,
    #[model(unique)]
    email: String,
}

impl FromRow for AutoUser {
    fn from_row(row: &Row) -> Result<Self, SqlError> {
        Ok(Self {
            id: row.get("id")?,
            email: row.get("email")?,
        })
    }
}

fn create_orm_table(session: &mut SqlSession) {
    session
        .execute(
            "CREATE TABLE orm_users (\
                id INT PRIMARY KEY,\
                name TEXT NOT NULL,\
                nickname TEXT,\
                active BOOLEAN NOT NULL,\
                score FLOAT\
            )",
            &[],
        )
        .expect("create ORM table");
}

fn active_user(
    id: i64,
    name: &str,
    nickname: Option<&str>,
    active: bool,
    score: Option<f64>,
) -> OrmUserActiveModel {
    OrmUserActiveModel {
        id: FieldState::Set(id),
        name: FieldState::Set(name.to_owned()),
        nickname: nickname
            .map(|value| FieldState::Set(Some(value.to_owned())))
            .unwrap_or(FieldState::Unset),
        active: FieldState::Set(active),
        score: score
            .map(|value| FieldState::Set(Some(value)))
            .unwrap_or(FieldState::Unset),
    }
}

fn id_only(id: i64) -> OrmUserActiveModel {
    OrmUserActiveModel {
        id: FieldState::Set(id),
        name: FieldState::NotSet,
        nickname: FieldState::NotSet,
        active: FieldState::NotSet,
        score: FieldState::NotSet,
    }
}

fn seed_users(session: &mut SqlSession) {
    create_orm_table(session);
    for id in 1..=6_i64 {
        let result = OrmUser::create(
            session,
            active_user(
                id,
                &format!("user-{id}"),
                (id % 2 == 0).then_some("even"),
                id % 2 == 0,
                Some(id as f64),
            ),
        )
        .expect("create ORM user");
        assert_eq!(result.affected, 1);
    }
}

#[path = "embedded_orm/model_tests.rs"]
mod model_tests;
#[path = "embedded_orm/query_tests.rs"]
mod query_tests;
#[path = "embedded_orm/raw_tests.rs"]
mod raw_tests;
