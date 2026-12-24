---------------------------- MODULE IndexFollow ----------------------------
\* The loop that follows PostgreSQL into a search index: windows, pages, errors, lost
\* answers, kills and restarts.
\* ../index_follow.spock covers which rows a page has, and what their torrents become.
\*
\* Variable   Written in the code by
\* loop       Follower::run and step (bitmagnet-search follow.rs)
\* window     Follower::step, from the watermark that the loop holds in memory
\* page       Follower::follow_window: how many pages of the window are done
\* indexed    FollowedIndex::refresh: a commit of the index, on disk when it returns
\* saved      Checkpoint::advance: the watermark file, replaced by one rename
\* known      Checkpoint: the watermark in memory, which the health check reports
\* left       Tantivy, in a commit that ends before its last step; clean_up in writer.rs
\* readable   the world: a disk or an operator can spoil the watermark file
\* broken     the world: PostgreSQL or the disk does not work
EXTENDS Integers, Sequences

CONSTANTS
    Pages,              \* the backlog: how many pages each window has
    \* Each of these breaks the design on purpose.
    PageLimit,          \* a window with more pages is refused (0: no limit)
    SavesFirst,         \* the watermark is saved when the window opens
    GoesOn,             \* a window that failed counts as done
    SkipsSpoiled,       \* with a spoiled watermark file, the loop starts at the present
    NeverCleansUp       \* what an interrupted commit left stays

Windows == 1..Len(Pages)
\* The backlogs that the configurations use. The one with an empty window has all sizes.
ThreeWindows == <<2, 0, 1>>
OneLarge == <<4>>
\* No window has more pages than this.
MostPages == 4
AllPages == {<<w, p>> : w \in Windows, p \in 1..MostPages}

\* An interrupted commit leaves files of deletions, one for each segment. The same work gets
\* the same names again, and then Tantivy refuses to write them. It can delete those that it
\* has listed. A power cut can keep a file and lose its entry in the list.
MostLeft == 2

VARIABLES loop, window, page, indexed, saved, known, readable, broken, left
vars == <<loop, window, page, indexed, saved, known, readable, broken, left>>
files == <<indexed, saved, readable>>

Init ==
    /\ loop = "waiting" /\ window = 0 /\ page = 0
    /\ indexed = {} /\ saved = 0 /\ known = 0
    /\ readable = TRUE /\ broken = FALSE
    /\ left = [listed |-> FALSE, unlisted |-> 0]

---------------------------------------------------------------------------
\* The outside world

Break == ~broken /\ broken' = TRUE /\ UNCHANGED <<loop, window, page, files, known, left>>
Repair == broken /\ broken' = FALSE /\ UNCHANGED <<loop, window, page, files, known, left>>

Ends ==
    /\ loop # "down"
    /\ loop' = "down" /\ window' = 0 /\ page' = 0
    /\ UNCHANGED <<files, known, broken>>

Kill ==
    /\ Ends
    /\ \/ UNCHANGED left
       \/ loop = "applying" /\ left' = [left EXCEPT !.listed = TRUE]

\* What was committed is on disk, which ../index_follow.spock checks. The watermark file may
\* go back, as in Rewind.
PowerCut ==
    /\ Ends /\ loop = "applying"
    /\ \E n \in left.unlisted..MostLeft : left' = [left EXCEPT !.unlisted = n]

Spoil ==
    /\ loop = "down" /\ readable
    /\ readable' = FALSE
    /\ UNCHANGED <<loop, window, page, indexed, saved, known, broken, left>>

\* An operator writes an older time into the file, and the changes since then run again.
Rewind(w) ==
    /\ loop = "down" /\ w <= saved
    /\ saved' = w /\ readable' = TRUE
    /\ UNCHANGED <<loop, window, page, indexed, known, broken, left>>

---------------------------------------------------------------------------
\* The loop

\* A writer that begins, after a rollback or a start, deletes what is listed. While the disk
\* does not work, that may fail.
CleanUp(before) ==
    \/ left' = [before EXCEPT !.listed = FALSE] /\ ~NeverCleansUp
    \/ left' = before /\ (broken \/ NeverCleansUp)

Start ==
    /\ loop = "down" /\ readable
    /\ loop' = "waiting" /\ known' = saved
    /\ CleanUp(left)
    /\ UNCHANGED <<window, page, files, broken>>

\* The code refuses to start with a file that it cannot read. Before, it did this.
StartAtThePresent ==
    /\ SkipsSpoiled /\ loop = "down" /\ ~readable
    /\ loop' = "waiting" /\ known' = Len(Pages) /\ saved' = Len(Pages) /\ readable' = TRUE
    /\ CleanUp(left)
    /\ UNCHANGED <<window, page, indexed, broken>>

Open ==
    /\ loop = "waiting" /\ known < Len(Pages)
    /\ loop' = "reading" /\ window' = known + 1 /\ page' = 0
    /\ saved' = IF SavesFirst THEN known + 1 ELSE saved
    /\ UNCHANGED <<indexed, known, readable, broken, left>>

Refused == PageLimit > 0 /\ Pages[window] > PageLimit

ReadPage ==
    /\ loop = "reading" /\ ~broken /\ ~Refused /\ page < Pages[window]
    /\ loop' = "applying"
    /\ UNCHANGED <<window, page, files, known, broken, left>>

ReadNoMore ==
    /\ loop = "reading" /\ ~broken /\ ~Refused /\ page = Pages[window]
    /\ loop' = "saving"
    /\ UNCHANGED <<window, page, files, known, broken, left>>

Commit ==
    /\ loop = "applying" /\ ~broken
    /\ loop' = "reading" /\ page' = page + 1
    /\ indexed' = indexed \cup {<<window, page + 1>>}
    /\ UNCHANGED <<window, saved, readable, known, broken, left>>

Save ==
    /\ loop = "saving" /\ ~broken
    /\ loop' = "waiting" /\ saved' = window /\ known' = window
    /\ window' = 0 /\ page' = 0
    /\ UNCHANGED <<indexed, readable, broken, left>>

\* An error ends the tick. The next one opens the same window again.
EndTick ==
    /\ window' = 0 /\ page' = 0
    /\ IF GoesOn THEN loop' = "waiting" /\ saved' = window /\ known' = window
                 ELSE loop' = "waiting" /\ UNCHANGED <<saved, known>>
    /\ UNCHANGED <<readable, broken>>

Refuse == loop = "reading" /\ ~broken /\ Refused /\ EndTick /\ UNCHANGED <<indexed, left>>
ReadFails == loop = "reading" /\ broken /\ EndTick /\ UNCHANGED <<indexed, left>>
\* Early, or in the last step when its files are written.
CommitFails ==
    /\ loop = "applying" /\ broken /\ EndTick /\ UNCHANGED indexed
    /\ CleanUp(left) \/ CleanUp([left EXCEPT !.listed = TRUE])
\* A file with that name is there. If it was not listed, it is now. Other work gets other
\* names, so Commit is possible too.
CommitRefused ==
    /\ loop = "applying" /\ ~broken /\ EndTick /\ UNCHANGED indexed
    /\ \/ left.listed /\ CleanUp(left)
       \/ left.unlisted > 0 /\ CleanUp([listed |-> TRUE, unlisted |-> left.unlisted - 1])
\* The commit is on disk, and the loop gets an error.
CommitUnanswered ==
    /\ loop = "applying" /\ broken /\ EndTick /\ UNCHANGED left
    /\ indexed' = indexed \cup {<<window, page + 1>>}
SaveFails == loop = "saving" /\ broken /\ EndTick /\ UNCHANGED <<indexed, left>>
\* The file has its new name, and the loop gets an error.
SaveUnanswered ==
    /\ loop = "saving" /\ broken
    /\ loop' = "waiting" /\ saved' = window
    /\ window' = 0 /\ page' = 0
    /\ UNCHANGED <<indexed, readable, known, broken, left>>

---------------------------------------------------------------------------
LoopStep ==
    \/ Open \/ ReadPage \/ ReadNoMore \/ Commit \/ Save
    \/ Refuse \/ ReadFails \/ CommitFails \/ CommitRefused \/ CommitUnanswered
    \/ SaveFails \/ SaveUnanswered

Next ==
    \/ LoopStep \/ Start \/ StartAtThePresent
    \/ Break \/ Repair \/ Kill \/ PowerCut \/ Spoil \/ \E w \in 0..Len(Pages) : Rewind(w)

Spec == Init /\ [][Next]_vars /\ WF_vars(LoopStep)

---------------------------------------------------------------------------
\* Rules

TypeOK ==
    /\ loop \in {"waiting", "reading", "applying", "saving", "down"}
    /\ window \in 0..Len(Pages) /\ (window = 0 <=> loop \in {"waiting", "down"})
    /\ page \in 0..MostPages /\ indexed \subseteq AllPages
    /\ saved \in 0..Len(Pages) /\ known \in 0..Len(Pages)
    /\ readable \in BOOLEAN /\ broken \in BOOLEAN
    /\ left \in [listed : BOOLEAN, unlisted : 0..MostLeft]

HasAll(n) == \A w \in 1..n : \A p \in 1..Pages[w] : <<w, p>> \in indexed

\* A window that counts as done has all its pages in the index: in the file, where a
\* restart begins, and in what the health check reports.
WatermarkIsTrue == HasAll(saved) /\ (loop # "down" => HasAll(known))

\* A restart never begins after the loop's own watermark, and a loop never goes back.
SavedIsNotBehind == loop # "down" => known <= saved

\* When the dependencies work again and the process stays up, the backlog ends.
Drains == <>[](~broken /\ loop # "down") => <>(saved = Len(Pages))
=============================================================================
