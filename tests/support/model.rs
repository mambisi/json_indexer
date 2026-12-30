//! Independent sorted-vector reference for document mutation tests.
pub struct Model<V>(Vec<(String, V)>);

impl<V> Model<V> {
    pub fn new() -> Self {
        Self(Vec::new())
    }
    fn find(&self, key: &str) -> Result<usize, usize> {
        self.0.binary_search_by(|(id, _)| id.as_str().cmp(key))
    }
    pub fn insert(&mut self, key: String, value: V) -> Option<V> {
        match self.find(&key) {
            Ok(i) => Some(std::mem::replace(&mut self.0[i].1, value)),
            Err(i) => {
                self.0.insert(i, (key, value));
                None
            }
        }
    }
    pub fn remove(&mut self, key: &str) -> Option<V> {
        self.find(key).ok().map(|i| self.0.remove(i).1)
    }
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&String, &V)> {
        self.0.iter().map(|(key, value)| (key, value))
    }
    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.0.iter().map(|(_, value)| value)
    }
}
impl<V> std::ops::Index<&str> for Model<V> {
    type Output = V;
    fn index(&self, id: &str) -> &V {
        &self.0[self.find(id).unwrap()].1
    }
}
