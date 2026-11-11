use rustc_hash::FxHashMap;
use std::hash::Hash;

/// Dense `u32` ids for values that many nodes or pods share (label
/// `key=value` pairs, taint sets, toleration sets).
#[derive(Debug, Clone, Default)]
pub struct Interner<T: Hash + Eq + Clone> {
    map: FxHashMap<T, u32>,
    items: Vec<T>,
}

impl<T: Hash + Eq + Clone> Interner<T> {
    pub fn new() -> Self {
        Self {
            map: FxHashMap::default(),
            items: Vec::new(),
        }
    }

    pub fn intern(&mut self, value: T) -> u32 {
        if let Some(&id) = self.map.get(&value) {
            return id;
        }
        let id = self.items.len() as u32;
        self.items.push(value.clone());
        self.map.insert(value, id);
        id
    }

    pub fn lookup(&self, value: &T) -> Option<u32> {
        self.map.get(value).copied()
    }

    pub fn get(&self, id: u32) -> &T {
        &self.items[id as usize]
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Every value with its id, in id order.
    pub fn iter(&self) -> impl Iterator<Item = (u32, &T)> {
        self.items.iter().enumerate().map(|(i, v)| (i as u32, v))
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}
