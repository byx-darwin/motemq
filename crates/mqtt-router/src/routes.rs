//! Derived from committed filters. Each ordinary peer gets one copy and
//! each distinct shared filter selects its own member in Client ID order.
use super::{
    Session,
    shared::{is_shared, target},
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

// Bound allocations and traversal even for hundreds of empty levels. Filters
// sharing the first eight levels are distinguished by the final matcher.
const INDEX_LEVELS: usize = 8;
type Peers = HashMap<String, usize>;

#[derive(Default)]
pub(super) struct Group {
    pub ids: BTreeSet<String>,
    // An ID is an ordering boundary. It need not be a current member.
    pub last: Option<String>,
}

#[derive(Default)]
pub(super) struct Routes {
    children: HashMap<String, Box<Routes>>,
    // Several deep ordinary filters can end at the same node.
    peers: Peers,
    groups: BTreeMap<String, Group>,
}

#[derive(Default)]
pub(super) struct Candidates<'a> {
    // A single matching node can be broadcast to without copying any IDs.
    first: Option<&'a Peers>,
    extra: HashSet<&'a str>,
    pub shared: BTreeMap<&'a str, &'a Group>,
}

impl<'a> Candidates<'a> {
    fn include(&mut self, node: &'a Routes) {
        if !node.peers.is_empty() {
            if let Some(first) = self.first {
                self.extra.extend(
                    node.peers
                        .keys()
                        .map(String::as_str)
                        .filter(|id| !first.contains_key(*id)),
                );
            } else {
                self.first = Some(&node.peers);
            }
        }
        self.shared
            .extend(node.groups.iter().map(|(k, v)| (k.as_str(), v)));
    }

    pub fn ordinary(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.first
            .into_iter()
            .flat_map(|ids| ids.keys().map(String::as_str))
            .chain(self.extra.iter().copied())
    }
}

impl Routes {
    pub fn add(&mut self, id: &str, key: &str) {
        let Some(filter) = target(key) else { return };
        let mut node = self;
        for level in filter.split('/').take(INDEX_LEVELS) {
            node = node.children.entry(level.to_owned()).or_default();
        }
        if is_shared(key) {
            node.groups
                .entry(key.to_owned())
                .or_default()
                .ids
                .insert(id.to_owned());
        } else {
            *node.peers.entry(id.to_owned()).or_default() += 1;
        }
    }

    pub fn group(&self, key: &str) -> Option<&Group> {
        let mut node = self;
        for level in target(key)?.split('/').take(INDEX_LEVELS) {
            node = node.children.get(level)?;
        }
        node.groups.get(key)
    }

    pub fn advance(&mut self, key: &str, last: String) {
        let Some(filter) = target(key) else { return };
        let mut node = self;
        for level in filter.split('/').take(INDEX_LEVELS) {
            let Some(child) = node.children.get_mut(level) else {
                return;
            };
            node = child;
        }
        if let Some(group) = node.groups.get_mut(key) {
            group.last = Some(last);
        }
    }

    pub fn remove(&mut self, id: &str, key: &str) {
        if let Some(filter) = target(key) {
            self.remove_path(id, key, filter.split('/').take(INDEX_LEVELS));
        }
    }

    fn remove_path<'a>(&mut self, id: &str, key: &str, mut path: impl Iterator<Item = &'a str>) {
        if let Some(level) = path.next() {
            if let Some(child) = self.children.get_mut(level) {
                child.remove_path(id, key, path);
                if child.children.is_empty() && child.peers.is_empty() && child.groups.is_empty() {
                    self.children.remove(level);
                }
            }
        } else if is_shared(key) {
            if let Some(group) = self.groups.get_mut(key) {
                group.ids.remove(id);
                if group.ids.is_empty() {
                    self.groups.remove(key);
                }
            }
        } else if let Some(count) = self.peers.get_mut(id) {
            *count -= 1;
            if *count == 0 {
                self.peers.remove(id);
            }
        }
    }

    pub fn forget(&mut self, id: &str, session: &Session) {
        for key in session.filters.keys() {
            self.remove(id, key);
        }
    }

    pub fn candidates(&self, topic: &str) -> Candidates<'_> {
        let mut matches = Candidates::default();
        self.collect(topic.split('/').take(INDEX_LEVELS), &mut matches);
        matches
    }

    fn collect<'a, 'b>(
        &'a self,
        mut path: impl Iterator<Item = &'b str> + Clone,
        matches: &mut Candidates<'a>,
    ) {
        // A trailing # also matches its parent when no levels remain.
        if let Some(rest) = self.children.get("#") {
            matches.include(rest);
        }
        if let Some(level) = path.next() {
            for key in [level, "+"] {
                if let Some(child) = self.children.get(key) {
                    child.collect(path.clone(), matches);
                }
            }
        } else {
            matches.include(self);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_members_are_not_expanded_as_ordinary_candidates() {
        let mut routes = Routes::default();
        let key = "$share/work/local/jobs/+";
        for n in 0..512 {
            routes.add(&format!("id-{n}"), key);
        }
        let found = routes.candidates("local/jobs/new");
        assert_eq!(found.ordinary().count(), 0);
        assert_eq!(found.shared.len(), 1);
        assert_eq!(found.shared[key].ids.len(), 512);
        assert!(
            routes
                .group(key)
                .is_some_and(|group| std::ptr::eq(found.shared[key], group))
        );
    }

    #[test]
    fn removing_one_filter_preserves_overlaps_and_prunes_empty_groups() {
        let mut routes = Routes::default();
        let key = "$share/work/local/jobs/+";
        for filter in [key, "local/jobs/+", "local/jobs/#", "local/jobs/new"] {
            routes.add("a", filter);
        }
        routes.add("b", key);
        assert_eq!(routes.candidates("local/jobs/new").ordinary().count(), 1);
        for filter in ["local/jobs/+", "local/jobs/#", "local/jobs/new"] {
            routes.remove("a", filter);
        }
        assert_eq!(routes.group(key).map(|g| g.ids.len()), Some(2));
        routes.advance(key, "b".into());
        routes.remove("b", key);
        assert_eq!(routes.group(key).map(|g| g.ids.len()), Some(1));
        assert_eq!(routes.group(key).and_then(|g| g.last.as_deref()), Some("b"));
        routes.remove("a", key);
        assert!(routes.children.is_empty());
        routes.add("a", key);
        assert!(routes.group(key).is_some_and(|g| g.last.is_none()));
    }
}
