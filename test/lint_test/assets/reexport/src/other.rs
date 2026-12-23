// a sibling does not own it, also when the path goes through another re-export
pub use crate::own::Kept;
pub(crate) use crate::own::Kept as Narrow;
pub use visibility::a::nine;

use crate::leaked::Leaked;
// past the re-export of `open`
use crate::open::inner::Opened;
// the only path there is from here
use crate::open::nested::inner::Seen;
use crate::own::Kept as Hidden;
const _: (Hidden, Leaked, Opened, Seen) = (Hidden, Leaked, Opened, Seen);
