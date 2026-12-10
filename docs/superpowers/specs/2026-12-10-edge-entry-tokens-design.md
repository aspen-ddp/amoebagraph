# Creating tokens in index and label entries, and removals that spare dangling copies

Addresses the Backlog item "Stale label entries after id reuse", and the first note of "Cleanup batches on busy
neighbours".

## The problem

V is durably removed while edge E (id X, label A) runs from N to V. While E dangles, X is used again for a new edge E'
out of N under another label, and E' is removed before V's cleanup reaches E. E's label-A entry is left behind.
Reproduced: N→V "knows", then N→M "likes" (or N→N), removed, then the cleanup.

Cause: an ordinary edge removal removes every copy in a vertex with the edge's id (`EdgeListPlanner.planEmbedded`,
`EdgeChanges.removeOut/removeIn: Set[GraphId]`, the list removal in `CommitAttempt`), so removing E' also drops E's
dangling copy from N. The cleanup's `namesOld` then finds no old copy in N and keeps the label entry. The design says
dangling edges belong to the removal tasks alone; the ordinary removal breaks that.

## Goals

- Ordinary removals never touch a dangling copy
- The cleanup decides whether an index or label entry still names the old edge without reading the neighbour's list,
  or locking it, past the node holding the neighbour's copy of the edge
- No leaked label entries in the reproduced cases; a regression test for each

Non-goals: label tree cleanup, the remaining locking of neighbour nodes the batch does not write (Backlog item 2, kept
and reworded), compatibility with existing stored databases.

## Approaches

- A: removals match the copy by id and creating token. No format change; fixes the cause
- B: store the creating token in index and label entries. Format change; the cleanup compares tokens and no longer
  reads the neighbour's whole outgoing list
- Chosen: both (the user's call). A fixes the cause; B makes the cleanup's decision exact and cheaper

## Design

A. Removals spare dangling copies
- A removed edge's copies are named by id and the creating token of the live copy read (both copies carry the same
  token). `EdgeChanges` and the commit's list removal match on both; a copy with the id and another token stays
- Within one transaction, removing X and creating X again still works: the removal matches the old token, the add
  carries the transaction's

B. Tokens in entries
- `IndexEntry.Live` becomes `Live(pointer, token)`, for vertex and edge index entries alike (the vertex's or edge's
  creating token, as in its record or copies). Proto: `IndexEntry` gains a `Live` message `{ bytes pointer; bytes token }`
  in place of the bare `pointer` field (field 1 reserved). `.live` keeps returning the pointer
- Label tree values (vertex and edge labels) become a protobuf `LabelEntry { bytes pointer; bytes token }` in place of
  the bare pointer bytes; `ObjectReads.labelEntryPointer` decodes it
- Writers: `CommitAttempt`'s index staging and `IndexStaging`'s label inserts write the transaction's token
- Cleanup (`CleanupBatch.add`): an entry names the old edge iff its token is the token of V's copy. The neighbour is read
  only to remove its copy: as far as the node holding it, never whole. A neighbour the register names is not read at
  all (its own cleanup deletes its copy). `namesOld` and the `whole` read go
- Existing databases must be recreated (none exist outside tests)

## Left to the builder

- Whether removal matching uses the token alone or the token plus "not dangling" as a check
- Test placement: the reproduced cases join `VertexCleanupSuite`'s reused-id tests; codec round trips join the records
  tests
- `docs/Design.md`: the stored format (entry values), and the removal and cleanup descriptions
- Backlog: drop item 1; item 2 loses its first note and the whole-list read; what remains is the locks on neighbour
  nodes read and not written
