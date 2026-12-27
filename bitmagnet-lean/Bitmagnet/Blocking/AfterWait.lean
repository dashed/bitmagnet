/-!
# One torrent and its mark through a sequence of filter writes

The ordinary manager and the classified writer serialize on the same lock. For a page they both
write, the second must read after the wait. This is the visible membership rule for a hash whose
cells neither age to zero nor coincide with another hash. It says nothing about acquiring the
lock. The two-writer tests check that premise and compare the rows and marks after every action.
-/

namespace Bitmagnet.Blocking.AfterWait

/-- Presence in torrents, and membership in the shared filter. -/
abbrev Row := Bool × Bool

def live : Row := (true, false)
def blocked : Row := (false, true)

inductive Effect where
  | noWrite
  | deleteHere
  | writeBeside

/-- A write to another cell on this page carries this hash's mark from its snapshot.
A refusal or an unfinished transaction has no visible effect. -/
def publish (now snapshot : Row) : Effect → Row
  | .noWrite => now
  | .deleteHere => blocked
  | .writeBeside => (now.1, snapshot.2)

/-- The next writer takes the page from the last commit. -/
def replay : Row → List Effect → Row
  | row, [] => row
  | row, action :: rest => replay (publish row row action) rest

/-- The caller asks only whether this torrent was ever successfully deleted. -/
def required : Row → List Effect → Row
  | row, [] => row
  | _, .deleteHere :: _ => blocked
  | row, .noWrite :: rest => required row rest
  | row, .writeBeside :: rest => required row rest

private theorem stays_blocked (rest : List Effect) : replay blocked rest = blocked := by
  induction rest with
  | nil => rfl
  | cons effect _ ih => cases effect <;> exact ih

theorem every_commit_and_no_refusal_counts (row : Row) (events : List Effect) :
    replay row events = required row events := by
  induction events generalizing row with
  | nil => rfl
  | cons effect rest ih =>
    cases effect with
    | deleteHere => exact stays_blocked rest
    | noWrite => exact ih row
    | writeBeside => exact ih row

/-- The first writer deletes this torrent. The second publishes the earlier copy of its page. -/
theorem reading_before_the_wait_can_lose_the_mark :
    publish (publish live live .deleteHere) live .writeBeside = (false, false) := rfl

end Bitmagnet.Blocking.AfterWait
