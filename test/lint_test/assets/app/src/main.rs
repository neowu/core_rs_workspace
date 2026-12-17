use visibility::parts::Kind;
use visibility::parts::Pair;
use visibility::parts::Source;
use visibility::state::Counter;

struct Zero;

impl Source for Zero {
    fn read(&self) -> u32 {
        0
    }

    fn skip(&self) {}
}

fn main() {
    visibility::entry();
    visibility::a::five();
    visibility::a::eight();
    visibility::a::nine();
    let _aliased = (visibility::a::thirteen(), visibility::a::fourteen());

    let kind = if Zero.read() == 0 { Kind::Used } else { Kind::Named };
    let _used = matches!(kind, Kind::Used);
    let _named = name(&kind) + other(&kind) + excused(&kind) + optional(Some(kind));
    let _first = Pair::new(1, 2).0 + visibility::named::FIRST;

    let mut counter = Counter::new();
    visibility::state::reset(&mut counter);
    rename(&mut counter);
    add(&mut counter);
    append(&mut counter);
    let mut options = visibility::state::options();
    options.retries += 1;
    options.delay += 1;
    let _read = counter.count + counter.total + options.retries + options.delay;
    let _located = (lost(None), lost_into(None), kept(None), plain(None));
}

// one change is a setter's worth
fn rename(counter: &mut Counter) {
    counter.name = String::new();
}

// two fields
fn add(counter: &mut Counter) {
    counter.count += 1;
    counter.total += 1;
}

// one field, twice
fn append(counter: &mut Counter) {
    counter.name.push('a');
    counter.name.push('b');
}

// a variant added later lands in the catch-all
fn name(kind: &Kind) -> u32 {
    match kind {
        Kind::Used => 1,
        _ => 0,
    }
}

// a binding catches all too
fn other(kind: &Kind) -> u32 {
    match kind {
        Kind::Used | Kind::Named => 1,
        rest => name(rest),
    }
}

fn excused(kind: &Kind) -> u32 {
    match kind {
        Kind::Used => 1,
        // lint: expect(wildcard_match), only one matters here
        _ => 0,
    }
}

// not an enum of the workspace
fn optional(kind: Option<Kind>) -> u32 {
    match kind {
        // lint: expect(wildcard_match)
        Some(Kind::Used) => 1,
        _ => 0,
    }
}

#[track_caller]
fn located(value: u32) -> u32 {
    value + std::panic::Location::caller().line()
}

struct Line(u32);

impl From<u32> for Line {
    #[track_caller]
    fn from(value: u32) -> Self {
        Line(located(value))
    }
}

// called from inside `Option::map`
fn lost(value: Option<u32>) -> Option<u32> {
    value.map(located)
}

// `Into::into` hands the caller on to a `From::from` that asks for it
fn lost_into(value: Option<u32>) -> Option<u32> {
    let line: Option<Line> = value.map(Into::into);
    line.map(|line| line.0)
}

fn kept(value: Option<u32>) -> Option<u32> {
    value.map(|value| located(value))
}

// the `From::from` behind this `Into::into` does not ask for the caller
fn plain(value: Option<u32>) -> Option<u64> {
    value.map(Into::into)
}

// called by no one, which rustc does not see for a `pub` item of a binary
pub fn idle() {}

#[cfg(test)]
mod tests {
    #[test]
    fn fixture() {
        support::fixture();
    }
}
