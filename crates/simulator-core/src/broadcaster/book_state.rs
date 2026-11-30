//! The books the broadcaster keeps for each book backend, one entry per book. The
//! broadcaster applies live updates with this rule, and a reader of stored updates
//! applies the same rule to rebuild the books the broadcaster held at a past
//! position.

use std::collections::BTreeMap;

use thiserror::Error;

use super::{BroadcasterBackend, BroadcasterStateEntry, BroadcasterUpdatePartition};

#[derive(Debug, Error, PartialEq, Eq)]
pub enum BookStateError {
    #[error("delta for {component_id} names backend {named}, not {backend}")]
    BackendMismatch {
        component_id: String,
        backend: BroadcasterBackend,
        named: BroadcasterBackend,
    },
    #[error("delta for {component_id} on backend {backend} has no book to update")]
    UnknownBook {
        component_id: String,
        backend: BroadcasterBackend,
    },
}

/// Applies the books of one update partition to `books`, the books of its
/// backend. An updated state keeps its book's descriptor, and books the partition
/// does not name stay. On error `books` may be partly updated and must be
/// discarded.
pub fn apply_book_update(
    books: &mut BTreeMap<String, BroadcasterStateEntry>,
    partition: &BroadcasterUpdatePartition,
) -> Result<(), BookStateError> {
    for entry in &partition.new_pairs {
        books.insert(entry.component_id.clone(), entry.clone());
    }
    for delta in &partition.updated_states {
        if delta.backend != partition.backend {
            return Err(BookStateError::BackendMismatch {
                component_id: delta.component_id.clone(),
                backend: partition.backend,
                named: delta.backend,
            });
        }
        let book =
            books
                .get_mut(&delta.component_id)
                .ok_or_else(|| BookStateError::UnknownBook {
                    component_id: delta.component_id.clone(),
                    backend: partition.backend,
                })?;
        book.state = delta.state.clone();
    }
    for removed in &partition.removed_pairs {
        books.remove(&removed.component_id);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::super::{
        test_support::{assert_dummy_state, dummy_state, protocol_component},
        BroadcasterRemovedPair, BroadcasterStateDelta,
    };
    use super::*;

    const BACKEND: BroadcasterBackend = BroadcasterBackend::Rfq;

    fn entry(id: &str, protocol: &str, label: &str) -> BroadcasterStateEntry {
        BroadcasterStateEntry::new(id, protocol_component(id, protocol), dummy_state(label))
    }

    fn update(
        new_pairs: Vec<BroadcasterStateEntry>,
        updated_states: Vec<(&str, &str)>,
        removed_pairs: Vec<&str>,
    ) -> BroadcasterUpdatePartition {
        BroadcasterUpdatePartition::new(
            BACKEND,
            7,
            new_pairs,
            updated_states
                .into_iter()
                .map(|(id, label)| BroadcasterStateDelta::new(id, BACKEND, dummy_state(label)))
                .collect(),
            removed_pairs
                .into_iter()
                .map(|id| BroadcasterRemovedPair::new(id, protocol_component(id, "rfq:bebop")))
                .collect(),
            BTreeMap::new(),
        )
    }

    fn assert_book(
        books: &BTreeMap<String, BroadcasterStateEntry>,
        id: &str,
        protocol: &str,
        label: &str,
    ) {
        let book = books.get(id);
        assert!(book.is_some(), "no book {id}");
        let book = book.unwrap_or_else(|| unreachable!());
        assert_eq!(book.component.protocol_system, protocol);
        assert_dummy_state(book.state.as_ref(), label);
    }

    #[test]
    fn an_update_inserts_replaces_and_removes_only_the_books_it_names() {
        let mut books = BTreeMap::new();
        for partition in [
            update(
                vec![
                    entry("bebop-a", "rfq:bebop", "a1"),
                    entry("bebop-b", "rfq:bebop", "b1"),
                ],
                Vec::new(),
                Vec::new(),
            ),
            update(
                vec![entry("native-a", "rfq:native", "n1")],
                Vec::new(),
                Vec::new(),
            ),
            update(
                vec![entry("bebop-c", "rfq:bebop", "c1")],
                vec![("bebop-a", "a2")],
                vec!["bebop-b"],
            ),
        ] {
            assert_eq!(apply_book_update(&mut books, &partition), Ok(()));
        }

        assert_eq!(
            books.keys().map(String::as_str).collect::<Vec<_>>(),
            ["bebop-a", "bebop-c", "native-a"]
        );
        assert_book(&books, "bebop-a", "rfq:bebop", "a2");
        assert_book(&books, "bebop-c", "rfq:bebop", "c1");
        assert_book(&books, "native-a", "rfq:native", "n1");
    }

    #[test]
    fn a_new_pair_replaces_the_descriptor_of_a_held_book() {
        let mut books = BTreeMap::new();
        for protocol in ["rfq:bebop", "rfq:native"] {
            let partition = update(
                vec![entry("book", protocol, protocol)],
                Vec::new(),
                Vec::new(),
            );
            assert_eq!(apply_book_update(&mut books, &partition), Ok(()));
        }

        assert_book(&books, "book", "rfq:native", "rfq:native");
    }

    #[test]
    fn an_update_of_a_book_not_held_fails() {
        let mut books = BTreeMap::new();
        let unknown = update(Vec::new(), vec![("book", "s1")], Vec::new());
        assert_eq!(
            apply_book_update(&mut books, &unknown),
            Err(BookStateError::UnknownBook {
                component_id: "book".to_string(),
                backend: BACKEND,
            })
        );
    }

    #[test]
    fn an_update_naming_another_backend_fails() {
        let mut books = BTreeMap::new();
        let mut mismatched = update(
            vec![entry("book", "rfq:bebop", "s1")],
            vec![("book", "s2")],
            Vec::new(),
        );
        mismatched.updated_states[0].backend = BroadcasterBackend::PropAmm;
        assert_eq!(
            apply_book_update(&mut books, &mismatched),
            Err(BookStateError::BackendMismatch {
                component_id: "book".to_string(),
                backend: BACKEND,
                named: BroadcasterBackend::PropAmm,
            })
        );
    }
}
