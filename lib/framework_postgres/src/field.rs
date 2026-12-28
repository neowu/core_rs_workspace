use std::marker::PhantomData;

use framework::exception;
use framework::exception::Exception;
use framework::write_str;

use crate::column::QueryParam;
use crate::column::WriteColumn;

pub struct Field<T, V> {
    column: &'static str,
    _marker: PhantomData<(T, V)>,
}

impl<T, V: WriteColumn + 'static> Field<T, V> {
    #[doc(hidden)]
    pub const fn __new(column: &'static str) -> Field<T, V> {
        Field { column, _marker: PhantomData }
    }

    #[inline]
    // lint: expect(unused_pub) api for other workspaces
    pub const fn is_null(&self) -> Cond<T> {
        Cond { column: self.column, inner: CondInner::IsNull, _row: PhantomData }
    }

    #[inline]
    // lint: expect(unused_pub) api for other workspaces
    pub const fn not_null(&self) -> Cond<T> {
        Cond { column: self.column, inner: CondInner::NotNull, _row: PhantomData }
    }

    #[inline]
    pub fn update(&self, value: V) -> Update<T> {
        Update { column: self.column, value: Box::new(value), _row: PhantomData }
    }

    #[inline]
    pub fn eq(&self, value: V) -> Cond<T> {
        Cond { column: self.column, inner: CondInner::Eq(Box::new(value)), _row: PhantomData }
    }

    #[inline]
    // lint: expect(unused_pub) api for other workspaces
    pub fn is_in(&self, values: Vec<V>) -> Result<Cond<T>, Exception> {
        if values.is_empty() {
            return Err(exception!("is_in values must not be empty, column={}", self.column));
        }
        Ok(Cond { column: self.column, inner: CondInner::In(Box::new(values)), _row: PhantomData })
    }
}

pub struct Cond<T> {
    column: &'static str,
    inner: CondInner,
    _row: PhantomData<T>,
}

enum CondInner {
    Eq(Box<dyn QueryParam>),
    // bind as one array param, so sql is same regardless of list size
    In(Box<dyn QueryParam>),
    IsNull,
    NotNull,
}

pub(crate) fn build_conditions<'a, T>(
    conditions: &'a [Cond<T>],
    sql: &mut String,
    params: &mut Vec<&'a dyn QueryParam>,
) {
    for (index, cond) in conditions.iter().enumerate() {
        if index == 0 {
            sql.push_str(" WHERE ");
        } else {
            sql.push_str(" AND ");
        }
        let column = cond.column;
        match cond.inner {
            CondInner::Eq(ref value) => {
                params.push(value.as_ref());
                write_str!(sql, "{column} = ${}", params.len());
            }
            CondInner::In(ref values) => {
                params.push(values.as_ref());
                write_str!(sql, "{column} = ANY(${})", params.len());
            }
            CondInner::IsNull => {
                write_str!(sql, "{column} IS NULL");
            }
            CondInner::NotNull => {
                write_str!(sql, "{column} IS NOT NULL");
            }
        }
    }
}

pub struct Update<T> {
    column: &'static str,
    value: Box<dyn QueryParam>,
    _row: PhantomData<T>,
}

pub(crate) fn build_update<'a, T>(updates: &'a [Update<T>], sql: &mut String, params: &mut Vec<&'a dyn QueryParam>) {
    for (index, update) in updates.iter().enumerate() {
        if index > 0 {
            sql.push_str(", ");
        } else {
            sql.push_str(" SET ");
        }
        params.push(update.value.as_ref());
        write_str!(sql, "{} = ${}", update.column, params.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestEntity;

    impl TestEntity {
        const ID: Field<TestEntity, i64> = Field::__new("id");
        const COL1: Field<TestEntity, String> = Field::__new("col1");
        const COL2: Field<TestEntity, i32> = Field::__new("col2");
        const COL3: Field<TestEntity, Option<String>> = Field::__new("col3");
    }

    #[test]
    fn build_conditions_empty() {
        let mut sql = String::from("SELECT 1");
        let mut params: Vec<&dyn QueryParam> = vec![];
        let conditions = vec![];
        build_conditions::<TestEntity>(&conditions, &mut sql, &mut params);
        assert_eq!(sql, "SELECT 1");
        assert!(params.is_empty());
    }

    #[test]
    fn build_conditions_in() {
        let mut sql = String::from("SELECT 1");
        let mut params: Vec<&dyn QueryParam> = vec![];
        let conditions = vec![TestEntity::ID.is_in(vec![1, 2, 3]).unwrap()];
        build_conditions(&conditions, &mut sql, &mut params);
        assert_eq!(sql, "SELECT 1 WHERE id = ANY($1)");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn is_in_empty() {
        assert!(TestEntity::ID.is_in(vec![]).is_err());
    }

    #[test]
    fn build_conditions_multiple() {
        let mut sql = String::from("SELECT 1");
        let mut params: Vec<&dyn QueryParam> = vec![];
        let conditions = vec![
            TestEntity::ID.eq(10),
            TestEntity::COL1.eq("value".to_owned()),
            TestEntity::COL3.not_null(),
            TestEntity::COL3.is_null(),
        ];
        build_conditions(&conditions, &mut sql, &mut params);
        assert_eq!(sql, "SELECT 1 WHERE id = $1 AND col1 = $2 AND col3 IS NOT NULL AND col3 IS NULL");
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn build_update_and_conditions() {
        let mut sql = String::from("UPDATE t");
        let mut params: Vec<&dyn QueryParam> = vec![];
        let updates = vec![TestEntity::COL2.update(99)];
        build_update(&updates, &mut sql, &mut params);
        let conditions = vec![TestEntity::ID.eq(10)];
        build_conditions(&conditions, &mut sql, &mut params);
        assert_eq!(sql, "UPDATE t SET col2 = $1 WHERE id = $2");
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn build_update_single() {
        let updates = vec![TestEntity::COL2.update(42)];
        let mut sql = String::from("UPDATE t");
        let mut params: Vec<&dyn QueryParam> = vec![];
        build_update(&updates, &mut sql, &mut params);
        assert_eq!(sql, "UPDATE t SET col2 = $1");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn build_update_multiple() {
        // a nullable column is set to NULL with update(None)
        let updates = vec![TestEntity::COL1.update("value".to_owned()), TestEntity::COL3.update(None)];
        let mut sql = String::from("UPDATE t");
        let mut params: Vec<&dyn QueryParam> = vec![];
        build_update(&updates, &mut sql, &mut params);
        assert_eq!(sql, "UPDATE t SET col1 = $1, col3 = $2");
        assert_eq!(params.len(), 2);
    }
}
