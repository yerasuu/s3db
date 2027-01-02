//! The order in which the requests of a race are carried out, where what a test checks depends on it. Left to how they
//! arrive, or to how long one takes, such a test can pass without the overlap that it is about.

use super::*;

/// What has happened so far at each key.
#[derive(Default)]
pub(super) struct Races {
    /// A `DELETE` found its `If-Match` met, and has yet to remove the object.
    looked: HashSet<String>,
    /// A `PUT` with `If-Match` was answered.
    written: HashSet<String>,
    /// How many requests [`Endpoint::TakesOneAtATime`] turned away.
    turned_away: HashMap<String, usize>,
}

/// Of the check for conditional deletes, whose writes race its deletes. Not of the one for conditional writes.
fn is_delete_probe(key: &str) -> bool {
    key.starts_with(PROBE) && !key.starts_with(PUT_PROBE)
}

/// Whether the driver sends `request` at the same time as others for its key, and not alone.
fn is_racing(request: &Request, stored: Option<&(Vec<u8>, u128)>) -> bool {
    match request.method.as_str() {
        "PUT" => String::from_utf8_lossy(&request.body).contains(", writer "),
        _ => is_delete_probe(&request.key) && passes(request, stored),
    }
}

fn passes(request: &Request, stored: Option<&(Vec<u8>, u128)>) -> bool {
    let named = request.headers.get("if-match");
    named
        .zip(stored)
        .is_some_and(|(named, (_, version))| is_met(named, Some(&etag(*version))))
}

impl Fake {
    fn stored(&self, key: &str) -> Option<(Vec<u8>, u128)> {
        self.objects.lock().unwrap().get(key).cloned()
    }

    async fn wait_until(&self, has_happened: impl FnMut(&Races) -> bool) {
        // It can't be closed, as the fake has the other end.
        let _ = self.races.subscribe().wait_for(has_happened).await;
    }

    fn turned_away_at(&self, key: &str) -> usize {
        self.races.borrow().turned_away.get(key).copied().unwrap_or_default()
    }

    /// In all.
    pub(super) fn turned_away(&self) -> usize {
        self.races.borrow().turned_away.values().sum()
    }

    pub(super) fn note_answered(&self, request: &Request) {
        if request.method == "PUT" && request.headers.contains_key("if-match") {
            self.races.send_modify(|races| {
                races.written.insert(request.key.clone());
            });
        }
    }

    /// A request with `If-Match` to [`Endpoint::DeletesOverlapping`]. The writes of the check for conditional deletes
    /// wait for a delete of their key to have looked, and a delete that has waits for a write to be answered before it
    /// removes the object: one of each is carried out, however they arrive.
    pub(super) async fn answer_overlapping(&self, request: &Request) -> Response {
        let key = &request.key;
        if request.method == "PUT" && is_delete_probe(key) {
            self.wait_until(|races| races.looked.contains(key)).await;
        }
        let stored = self.stored(key);
        if request.method == "DELETE" && passes(request, stored.as_ref()) {
            self.races.send_modify(|races| {
                races.looked.insert(key.clone());
            });
            self.wait_until(|races| races.written.contains(key)).await;
        }
        self.answer(request, stored)
    }

    /// A request that [`Endpoint::TakesOneAtATime`] counts. One of a race stays under way until another for its key has
    /// been turned away, so that every race has one that is.
    pub(super) async fn answer_one_at_a_time(&self, request: &Request, status: u16, code: &str) -> Response {
        let key = &request.key;
        if !self.writing.lock().unwrap().insert(key.clone()) {
            self.races
                .send_modify(|races| *races.turned_away.entry(key.clone()).or_default() += 1);
            return error(status, code);
        }
        let stored = self.stored(key);
        if is_racing(request, stored.as_ref()) {
            let before = self.turned_away_at(key);
            self.wait_until(|races| races.turned_away.get(key).is_some_and(|&now| now > before))
                .await;
        }
        self.writing.lock().unwrap().remove(key);
        self.answer(request, stored)
    }
}
