# Yggdrasil – A Failure under `fail_fast` Finishes its Request (PRD)

## Version
v0.5 (2026-11-30, approved for planning on 2026-12-01; v0.4 2026-11-30;
v0.3 2026-11-30; v0.2 2026-11-26; v0.1 2026-11-26)

## Status
**Implemented, and merged into the release branch, `release/next`, on
2026-12-09.** Section 11 records what was built, what was corrected on the
way and what was not verified. The change reaches `dev` and `main` only
together with the move of the plan document to the next family (section
4).

Approved for planning by the owner on 2026-12-01. The text was v0.5,
unchanged.

Corrected on 2026-12-02, in section 3.3: a refusal over the plan's tokens
shows that the refused call wrote nothing, not that the result is absent.
Decided by the owner. Nothing else changed.

Corrected on 2026-12-03, in section 3.3: a newer token makes the daemon
settle the pending result first, and it writes again only when the
document does not already hold the result. Agreed by the owner. Nothing
else changed.

Corrected on 2026-12-08, in section 4: a failed `fail_fast` plan no longer
runs again on a change to its document once the failure is recorded for
the current request, as section 3.2 already says. Noted the same day, in
section 7: by the owner's decision, no pull request into `dev` is opened
to show the release check failing on GitHub. Both wordings were shown to
the owner and agreed. Nothing else changed.

Closed on 2026-12-09, after the merge. This text is a record of that day.
The closing changes no requirement and no decision. It adds section 11. It
describes later work in its own words. It writes "the next family" where
the drafts gave that family its number: the family is made by later work
on the release branch, which is not approved yet. And it describes an
external UI without naming it.

This is the first work on the release branch. The work that follows it
there is still in draft, and the owner approves each draft when its turn
comes.

Written by Claude, reviewed by Codex and the owner, approved by the owner.
Facts about the code were read from Yggdrasil `dev` at `e67e50f`, which
does not differ from v0.6.0 in the files this PRD is about. The owner was
shown the wording of v0.2, and agreed to it, before it replaced v0.1. For
v0.3 the owner agreed to the changes as they were proposed. For v0.5 the
owner answered two questions, and the rest was applied as proposed.

Where it comes from. Work on a startup sweep, which comes later, showed
that after a restart the daemon cannot tell a failed `fail_fast` plan it
has already dealt with from one it has not. The owner chose to remove the
cause.

**Changes in v0.5**, 2026-11-30. The rule itself is as in v0.2.

1. The operator texts say what the daemon knows and no more. A
   result whose recording could not be confirmed may be in the document
   all the same, and a restart then runs nothing (sections 3.2, 3.3, 3.4
   and 7).
2. A result that is refused for good has a row of its own (sections
   3.3 and 7).
3. *Decided by the owner on 2026-11-30:* the check reports and
   prevents nothing, and that is enough for now. No setting on GitHub is
   changed, and a release is tagged by hand (section 3.5; decision 6).
   v0.4's sentence that the docs workflow can publish from any branch was
   wrong and is corrected.

**Changes in v0.4**, 2026-11-30, on the owner's decision of that day.

1. The release's work is done on a release branch, not on `dev` (decision
   5). This change is made there and reaches `dev` only with the move to
   the next family. Sections 3.1, 3.5, 4, 6 and 8 say so. The rule, and
   everything v0.3 changed, is as it was.

**Changes in v0.3**, 2026-11-30. The rule itself is as in v0.2.

1. The table of section 3.1 is headed as the rule of the next family, and
   the helper's condition of use is stated. The reader example of section 4
   is narrowed to a document marked family 1.
2. Section 3.3 tells three states of the store apart, where v0.2 said that
   the plan document "says finished and failed". Run-once's exit code is
   worded to match (sections 3.2 and 7).
3. The criterion on reusing steps names both of the engine's conditions
   (section 7).
4. *Decided by the owner on 2026-11-30:* this PRD makes the first breaking
   change of the cycle, so it also builds the check that holds the release
   back (section 3.5, new; decision 4).

**Changes in v0.2**, 2026-11-26.

1. v0.1 said that the change is compatible within plan-document family 1.
   It is not, and section 4 now says so. *Decided by the owner on
   2026-11-26:* the change is made on the development branch and released
   only together with the move of the plan document to the next family.
   Sections 4, 6 and 8.
2. The rule is narrowed to the two endings it is about, and stated as the
   whole table of what the public helper answers (section 3.1). v0.1's
   wording turned four answers round and misdescribed today's answer for a
   success.
3. A result is recorded for the request the attempt was admitted with,
   which need not be the latest one (sections 3.2 and 7).
4. The criterion on schema conformance is stated for a plan that was valid
   to begin with (section 7).

## 1. Overview

Today a plan that fails under `fail_fast` stays open. Its request is not
recorded as finished, the plan stays eligible, and it runs again whenever a
change to its document is delivered.

This PRD records such a failure as what it is: the request is finished, and
it failed. The plan runs again when someone asks for it, as a failed
`continue_independent` plan does today.

Who needs it:

- the daemon that runs unattended, which must not run failed work again
  because a change was delivered twice or because it restarted;
- everyone who reads a plan document, a person or a program: the document
  then shows that the plan failed;
- the startup sweep, which can then run every plan it finds.

## 2. Problem Statement

Read from the code and the documentation:

- Which endings finish a request is one rule, `finishes_request` in
  `yggdrasil.contract.read`. The finalizer, both stores and the execution
  coordinator follow it. Today it says: a success finishes the request;
  under `continue_independent` so does a failure that drained and a
  preflight rejection; under `fail_fast` no failure does.
- "A `fail_fast` plan therefore keeps its established behavior: after a
  failure, it runs again on its next change"
  (`docs/reference/plan_execution.md`).

What follows from that today:

1. *A failed plan looks like one that has not run.* Its document says
   approved, with `executed_run_token` below `run_token` and no result.
   Only the status snapshot shows the failure.
2. *"Its next change" is any delivery of any change to the document.* That
   includes the same change delivered a second time, and an edit that had
   nothing to do with running the plan. The project's design principles
   ask that handling a change twice "must not run work twice".
3. *There are two ways to run a plan again, by policy.* For a failed
   `continue_independent` plan, "approving it again changes nothing. It
   needs a new request". For a failed `fail_fast` plan, any change will do.
4. *A restart cannot leave failed work alone on the plan document's word.*
   It needs evidence from somewhere else, and that evidence has gaps.

What does not depend on the rule:

- When a realm plans again, planning replaces the plan's document with a
  new generation, whatever state the old request is in.
- Raising `run_token` runs a plan again. It "works for any plan" and is the
  documented way (`docs/reference/plan_execution.md`, "Requesting a
  rerun").

## 3. Design

### 3.1 The rule

Two endings change. Under `fail_fast`, a first failure and a preflight
rejection now finish the request, as failed.

*(changed in v0.3)* The tables give the rule of the next plan-document
family; the second sets it beside family 1's. Until the move to that
family, it is the rule that the release branch applies to the plans it
writes. The tables say which endings *qualify to be recorded as
finishing*. They are not a verdict on a request in a given document:
section 3.3 says what a document shows.

| How the attempt ended | Under `fail_fast` | Under `continue_independent` |
| --- | --- | --- |
| Every step succeeded or was reused | Finished, succeeded | Finished, succeeded |
| Every step that could run ran, with some failed or blocked | Does not occur | Finished, failed |
| A step failed and the attempt stopped (`failed_fast`) | **Finished, failed.** Today: not finished | Does not occur |
| Rejected by preflight | **Finished, failed.** Today: not finished | Finished, failed |
| Cancelled | Not finished | Not finished |
| Aborted by an infrastructure failure | Not finished | Not finished |

- The policy still decides how a failure ends the attempt: stop at once, or
  finish the independent branches.
- A cancelled attempt and one that an infrastructure failure aborted stay
  unfinished. Neither ended on the plan's own terms.

*(changed in v0.2)* `finishes_request(outcome, termination_reason,
failure_policy)` keeps its name and its arguments. It is a public helper
and answers for any values, so this is its whole table:

| outcome | reason | policy | Family 1, as released | The next family |
| --- | --- | --- | --- | --- |
| `succeeded` | `completed` | any value | yes | yes |
| `failed` | `completed` | `continue_independent` | yes | yes |
| `failed` | `preflight_rejected` | `continue_independent` | yes | yes |
| `failed` | `failed_fast` | `fail_fast` | no | **yes** |
| `failed` | `preflight_rejected` | `fail_fast` | no | **yes** |
| anything else | | | no | no |

"Anything else" includes the two pairings no engine produces
(`failed/completed/fail_fast` and
`failed/failed_fast/continue_independent`), every failed ending under a
policy that is unknown or absent, and every outcome or reason that is not
one of the contract's words. A success finishes its request whatever the
policy says, as today.

*(new in v0.3)* The helper takes three values and no family, and an attempt
report carries none. So its condition of use is stated where it is
documented: the caller has established that this rule applies to the plan,
from the plan document's family, and never from a report or a snapshot.

- Yggdrasil's own callers, the coordinator and the finalizer, act only on a
  plan whose family the release permits them to execute and to change.
- Showing a result that is already recorded predicts no ending, and does
  not need the helper.
- If the release keeps an operation on a family-1 plan that has to predict
  an ending, that operation uses family 1's released rule, the first
  column, and the two triples that differ are tested with both answers.
  Which operations remain is decided with the move to the next family,
  which is later work.
- No argument is added, no second family is executed, and the snapshot is
  not changed.

### 3.2 What follows

- The coordinator records a `fail_fast` failure the way it records a
  `continue_independent` one. *(changed in v0.2)* The result is recorded
  for the request the attempt was admitted with: `executed_run_token`
  becomes that request's token, and `last_finalized_execution` holds the
  result, with outcome `failed` and how the attempt ended.
- If that request is still the latest one, the plan is then no longer
  eligible, and a change to its document starts nothing, however often it
  is delivered. If a newer request arrived while the attempt ran, the plan
  stays eligible for the newer one.
- A plan runs again on a new request: `run_token` raised by one, or a new
  generation when its realm plans again.
- The attempt itself does not change: its steps, its events, its report and
  its snapshot are as today, and `failed_fast` still means "stopped at the
  first failure". A direct `Engine.run` call behaves as today.
- *(changed in v0.5)* A result whose recording could not be confirmed is
  kept pending in memory, as it is today for every other finished request.
  A restart loses that memory and nothing else. What the plan document then
  holds decides, and it may hold the result (section 3.3).
- Run-once exits with code 1 for a failed plan, as today. *(changed in
  v0.3)* The code says that the attempt failed. It does not say that the
  result was stored (section 3.3).
- The log line that resolves the request says that the plan finished with
  failures and runs again only on a new request. Its level stays ERROR.

### 3.3 What an operator sees and does

*(rewritten in v0.3 and in v0.5)* After an attempt has failed, the daemon
knows one of four things, and it says which. The log line, run-once's
output and the release notes tell them apart. None of them says more about
the store than the daemon knows.

| What the daemon knows | What is true | What an operator does |
| --- | --- | --- |
| The failure is recorded, and there is no newer request | The current request is finished and failed. The document names the attempt | Fixes the cause and asks for a rerun |
| The failure is recorded, and a newer request is already open | The request that failed is the older token, and the log names it. The newer one is open and runs | Nothing. Asking again would add a request |
| Recording could not be confirmed | The attempt failed. Whether the document holds the result is not known: a write can land and lose its acknowledgement. The daemon keeps the result in memory and does not run the plan again | Nothing because of this alone |
| Recording was refused for good | The attempt failed. Its result is not applied, now or later, and nothing is kept pending. The plan was planned again as a new generation, was deleted or given to another authority, changed family, or another execution recorded the request first. The log names the generation and the token that were attempted, and the reason | Nothing for the old request. Whether anything runs is decided by the plan as it now stands, on its own approval, tokens and authority |

When recording could not be confirmed:

- A restart loses the daemon's memory of the result, and only that. A fresh
  read then decides. If the result is recorded for the current token, the
  plan is finished and does not run. If it is not, and that request is
  still the open one, the plan is eligible and may run again. If a newer
  token is open, that request is the one that may run.
- Raising `run_token` is a request to run the plan again. No text advises
  it because a write was not confirmed. *(corrected on 2026-12-03)* What
  stays true, and the pages say it: a newer token makes the running daemon
  settle the pending result first. If the document already holds it,
  nothing more is written; otherwise it tries the write once more. Only
  then does it run the new request.
- The log line says that recording could not be confirmed. Today it says
  "could not be recorded", for every ending. It is reworded for every
  ending: one state has one wording.
- *(corrected on 2026-12-02)* A result is also kept pending when the plan's
  tokens are not a valid pair. Then the finalizer refuses the call and
  writes nothing, the log gives its refusal, and today's guidance holds. A
  refused call does not show that an earlier try wrote nothing.

When recording was refused for good, no text promises that the old request
is finished later, or that it is run again. Two cases that look alike are
kept apart. Raising the token while the attempt runs refuses nothing: the
older result is recorded behind the newer request (the second row).
Planning the plan again does refuse it (the fourth row).

The mechanisms behind the third and fourth rows are today's, unchanged: the
bounded tries, the pending result and the refusal. What changes is that a
failure under `fail_fast` now reaches them.

- To run a plan again once the cause is fixed: raise `run_token` by one, as
  "Requesting a rerun" describes, or let the realm plan again.
- What no longer works: changing or saving the plan document again in order
  to make it run.

### 3.4 Documentation

The pages that state today's rule, each rewritten:

- `docs/reference/plan_execution.md`: the table "Which endings finish a
  request", the paragraph on the "established behavior", the example in
  which a `fail_fast` failure leaves an earlier success in
  `last_finalized_execution`, and "Requesting a rerun", which becomes the
  one way to rerun a finished request.
- The realm authoring guide's table of failure policies.
- The troubleshooting entries "A finished plan does not run again" and
  "Plan rejected before any step ran".
- The test realm's reference page, where it describes a `fail_fast`
  failure.
- The contract page's description of `finishes_request`.
- *(new in v0.5)* `docs/reference/plan_execution.md`, "When a result cannot
  be recorded", and the troubleshooting entry "Result could not be
  recorded". Both say that a restart loses the pending result and that the
  old request then runs again, and both give raising `run_token` as the way
  to recover. They are reworded to section 3.3.
- The Atlas, in both places it is published: the plan simulator shows a
  preflight rejection and a first failure under `fail_fast` as unfinished.

These pages reach the public only with the release (section 4).

### 3.5 The check on the release

*(new in v0.3; rewritten in v0.4 and in v0.5. Decided by the owner on
2026-11-30)*

This is the first change of the cycle that is incompatible with a released
family. So it is the first work on the release branch: the owner cuts that
branch from `dev`, and this PRD's pull request goes into it. `dev` and
`main` never carry this change under family 1.

The same pull request adds, in the code repository:

- a note that an unreleased breaking change of the plan document is in;
- a check that fails while the note is there and planning still writes a
  released family. It runs for a pull request into `dev` or `main`, and
  for a tag;
- the condition that the docs workflow publishes from `main` only;
- *(new in v0.5)* one line in the repository's own notes on releasing: a
  pull request whose check is red is not merged into `dev` or `main`, and
  the check is run on a commit before it is tagged.

*(new in v0.5)* **What the check is, and what it is not.** It reports. It
prevents nothing:

- A failed check leaves a pull request's merge button where it is. On
  2026-11-30 neither `dev` nor `main` had branch protection or a required
  check, and the repository had no ruleset.
- A check that runs for a tag runs after the tag exists.

*Decided by the owner on 2026-11-30:* that is enough for now. No setting on
GitHub is changed, and a release is tagged by hand, as today. The owner's
words: "checks turning red are enough". The owner gave the decision and no
reasons. Why it holds, as Claude reads it, so that it is not taken for a
gap:

- the wrong step is not at hand to begin with. The breaking change is on
  the release branch and nowhere else;
- every change reaches `dev` and `main` through a pull request, the owner
  merges it, and the owner makes the tag. A red check on that pull request
  is what that person needs to see;
- stricter forms cost little to add later, and section 10 lists them.

Publishing is already held by a setting. The repository's Pages
environment admits deployments from `dev` and `main` only (read on
2026-11-30), so a docs run started from the release branch cannot publish.
The release branch is not added to that setting. The workflow's own
condition also keeps a run started by hand from `dev` from publishing.
v0.4 said that the workflow "can be started by hand from any branch". It
can be started, and from the release branch it cannot publish.

A later breaking change of the cycle adds to the note. The move to the
next family removes it, and the check then passes for the pull request of
the release branch into `dev`.

The note is the code repository's own; nothing from the drafts is copied
there. How the note and the check look is for planning. So is how
the tests workflow comes to run for the release branch, which has to be in
place before this pull request: today it runs for `dev` and `main` only.

## 4. Compatibility

*(rewritten in v0.2)*

**This change is incompatible with plan-document family 1.**

- The contract page calls a change compatible "when a reader or writer that
  does not know about it can ignore it and still reach correct conclusions
  and take correct actions". A reader of v0.6.0 passes for a document marked family 1,
  which is what the release branch writes until the move: it reads a recorded
  `fail_fast` failure as finished and failed. *(v0.3)* A document marked
  with the next family it does not read at all. An executor of v0.6.0 does
  not: given an open request, it leaves a failed `fail_fast` plan open and
  runs it again when its document is delivered again. v0.1 looked at the
  reader only.
- No document changes shape. The schema of family 1 already allows the
  recorded result. That is why a reader passes, and why the next family
  can keep the shape.

*(decided by the owner on 2026-11-26)* So the change is not released under
family 1:

- *(changed in v0.4)* It is made on the release branch, where plan
  documents still say family 1 until the last step of the cycle.
- It is released only together with the move of the plan document to the
  next family. That move is later work on the release branch, and this
  change is the first it has to carry. It settles what a release needs:
  what it does with family-1 plans, the order of upgrading, rolling back,
  and the tests across the two families.
- *(changed in v0.4)* It reaches `dev` only with that move, when the
  release branch is merged. Nothing is tagged or published from the release
  branch. The check of section 3.5 reports a slip.

What changes for a person, and the release notes say it: a `fail_fast` plan
that fails is finished. *(corrected on 2026-12-08)* Once the failure is
recorded for the current request, it no longer runs again when its document
changes. A rerun is a new request.

Realms change nothing. A person or a program that relied on a failed
`fail_fast` plan running again when its plan document changes asks for a
rerun instead. That is a release note, not documentation on how to move
between releases.

## 5. Out of Scope

- The move to the next family, and everything about family 1 after it.
- What a cancelled attempt or an attempt aborted by an infrastructure
  failure does to its request.
- What each policy stops and what it lets finish.
- Retries.
- Helpers for approving and rerunning.
- Changes in an external UI's own repository (section 6).
- Two open questions of the project's design principles, which this PRD
  touches and does not settle:
  - *History.* `last_finalized_execution` is one slot holding the latest
    finished result. With this PRD a failure under `fail_fast` is such a
    result, so it replaces an earlier success in that slot. Today the
    documentation gives the opposite example. That follows from what the
    slot already means. Whether each request should leave a durable record
    stays open.
  - *Single execution.* This removes one way in which work ran twice. It
    does not promise that work runs once.

## 6. Relation to Other Drafts

The work below comes later.

- The move of the plan document to the next family releases this change.
  Until it is in, this change exists on the release branch only. This PRD
  builds the check that the move relies on.
- A startup sweep needs this first. With it, every eligible plan the sweep
  finds is one to run, and the sweep reads plan documents only.
- Parallel steps: a failure among parallel steps under `fail_fast` signals
  the running steps, waits for them and ends `failed_fast`. With this PRD
  that ending is recorded. Nothing else changes there.
- Monitoring, recovery and cancellation of step jobs: unchanged. A rerun
  is a new request, and the job record decides whether its step attaches
  or submits.
- Helpers for approving and rerunning, and an external UI's write actions:
  "rerun" becomes the same action for both policies.
- An external UI reads what the documents say and words what it reads. Its
  sample data and tests that show a failed `fail_fast` plan as unfinished
  are updated in its own repository.

## 7. Success Criteria

- A `fail_fast` plan whose step fails: the attempt ends `failed_fast`. The
  plan document then records the result for the request the attempt was
  admitted with, with outcome `failed` and that ending. With no newer
  request, the plan is not eligible.
- Handing that plan to the daemon again, or changing its document without
  raising `run_token`, starts no attempt.
- Raising `run_token` runs it again. *(changed in v0.3)* A step that had
  succeeded is reused when its success fingerprint matches and its declared
  outputs exist. A step whose output is missing, or whose fingerprint no
  longer matches, runs again. The step that failed runs when it is reached.
  The engine's rule for reuse is not changed, and its existing tests stay.
- *(new in v0.2)* `run_token` is raised while a `fail_fast` attempt is
  running, and the attempt fails: the failure of the older request is
  recorded once, the newer request is still open, and the coordinator then
  admits it.
- A `fail_fast` plan that preflight rejects is recorded the same way.
- A `continue_independent` plan behaves exactly as today.
- A cancelled attempt, and one aborted by an infrastructure failure, leave
  the request eligible under both policies.
- *(changed in v0.5)* A result whose recording cannot be confirmed is kept
  pending, also for a `fail_fast` failure. Two cases, each ending with a
  new coordinator over the same store, which is what a restart is:
  - no try lands: the request is still open, and it is run again;
  - the last try lands and loses its acknowledgement: the result is found
    recorded, and nothing is run.

  With the run token raised before the restart, the newer token is the one
  that runs, in both cases.
- *(new in v0.5)* The plan is planned again between the admission and the
  recording of a `fail_fast` failure: recording is refused for good, the
  new generation holds no result of the old one, nothing is kept pending,
  and the new generation still waits to run on its own approval. The
  criterion above, with the token raised in the same generation, is the
  contrast: there the failure of the older request is recorded.
- Run-once exits with code 1 for a failed `fail_fast` plan, also when
  recording could not be confirmed or was refused.
- *(changed in v0.5)* The four rows of section 3.3, each with what the log
  names. No text says that a result is absent when that is not known, and
  none advises raising `run_token` because a write was not confirmed.
- *(changed in v0.2)* A plan that was valid against the schema of its
  family is still valid after its failure is recorded. A plan that was
  already invalid and reached preflight, for example with a step ID that
  is not a string: its recorded result and report conform, and its plan
  body and its earlier problems are kept as they were. A refusal at
  admission has no attempt and records nothing. Nothing checks the whole
  document at run time, and nothing repairs a plan.
- *(changed in v0.2)* `finishes_request` and the storage adapter answer as
  the second table of section 3.1 says, on every row. *(v0.3)* The page
  that documents the helper states its condition of use.
- *(new in v0.3; changed in v0.5)* With the note of section 3.5 in and
  planning writing family 1, the check fails for a pull request into `dev`
  or `main`, and for a tag. Without the note it passes: a commit of `dev`
  passes it in a pull request into `main`, so an ordinary fix stays
  releasable all through the cycle. What is tested is that the check
  reports. That a merge or a tag is refused is not claimed (section 3.5).
  *(decided by the owner on 2026-12-08)* Evidence from GitHub is collected
  for a pull request into `main` and for a tag, outside upstream, and not
  for a pull request into `dev`. For `dev`, this rests on the workflow
  file, which names both branches on one line, and on the test that reads
  that line.
- *(new in v0.5)* The docs workflow carries its `main` condition, and the
  Pages environment admits no branch but `dev` and `main`. No run is
  started from another branch to try it: one that did publish would put
  unreleased pages on the public site.
- The pages of section 3.4 state the new rule.

The tests across the two families belong to the move to the next family.

## 8. Decisions

By the owner, 2026-11-26:

1. A failure under `fail_fast` finishes its request.
2. It is a PRD of its own, in front of the startup sweep.
3. The change is incompatible with family 1. It is released only with the
   move to the next family. As decided that day it was made on `dev`;
   decision 5 changed the place.

By the owner, 2026-11-30:

4. This PRD builds the check of section 3.5, because it makes the first
   breaking change.
5. The release's work is done on a release branch, and this PRD is the
   first on it. `dev` stays free for fixes.
6. The check of section 3.5 reports and prevents nothing, and that is
   enough for now: "checks turning red are enough". No setting on GitHub is
   changed for it, and a release is tagged by hand, as today. A release
   command that checks first "sounds like a good improvement for the
   future" (section 10).

## 9. Open Questions

None for the owner.

For planning. *(closed on 2026-12-09)* Both were settled there, and
section 11 gives the answers:

1. Whether the log line for a recorded `fail_fast` failure stays at ERROR,
   as proposed, or moves to WARNING, where a `continue_independent` failure
   that drained is logged today.
2. The form of the note and the check of section 3.5, how the tests
   workflow covers the release branch, and where the line on releasing
   goes in the repository's notes.

## 10. Possible Future Uses

- A plan that asks to be run again when its document changes, as a choice
  the plan states. Today that behaviour is a side effect of `fail_fast`.
  Needs: nothing from this design. It would be a third policy or a flag,
  which is a change to the plan document and so a contract decision.
- The check of section 3.5 as a required check on `dev` and `main`, so that
  GitHub refuses the merge. Needs: admin rights on the repository, and
  nothing from this design.
- A release command that confirms the commit is the head of `main`, runs
  the check, and only then makes the tag. Needs: nothing from this design.

## 11. Implementation Outcome

*(added on 2026-12-09, when the PRD was closed)*

Implemented on `feature/fail_fast_failure_finishes_request`, branched from
`752def2` on `release/next`, and merged into that branch by PR #124 as
`d518e38` (2026-12-09): 17 commits, 38 files. `752def2` is `dev` at
`e67e50f` plus one commit, which makes the tests workflow run for release
branches. Section 3.5 asks for that before this pull request.

**Nothing was released by the merge.** On 2026-12-09, after it, `dev` was
still at `e67e50f` and `main` at `949409a`, no tag had been added since
`v0.6.0`, and no docs run had been started from the release branch or the
feature branch.

**The check on the release (2026-12-01).** The check is
`tests/contract/release_check.py`, run as `python -m
tests.contract.release_check` by a workflow of its own,
`.github/workflows/release-check.yml`, for pull requests into `dev` and
`main` and for every tag. It reads the note,
`tests/contract/unreleased_breaking_changes.toml`, which has one entry for
each change. It passes while there is no note, and fails when the note
cannot be read. The docs workflow's deploy job now requires the upstream
repository and `main`. The line on releasing is in the "Releasing a
baseline" steps of `tests/contract/documents/README.md`. Commits `ea8d226`
and `bf66f32`.

**The rule, and its recording (2026-12-02).**
`contract.read.finishes_request` and its storage adapter answer as the
second table of section 3.1 says. The tests compare them with the released
rule, and they differ on exactly the two changed endings. The coordinator
records a `fail_fast` failure and a preflight rejection for the request
the attempt was admitted with. The corpus's current edition gains a
recorded `fail_fast` failure and a recorded preflight rejection; the
frozen `v0.6.0` edition is unchanged. The note, with this change as its
one entry, comes in the same commit as the rule, `9ae3e8d`. Commits
`9781010`, `9ae3e8d`, `b481f9c`, `554ea55`, `b971331` and `68ab1b0`.

**What the log says (2026-12-02 to 2026-12-03).** The line that resolves a
finished request says which of the four things of section 3.3 is known,
with the same phrases for the state of the recording after a success and
after every kind of failure. Only a failure recorded with no newer request
open adds that the plan runs again only on a new request. A recorded
finalization names the plan's stored run token, so that the line can say
that a newer request is open. The line for a recorded `fail_fast` failure
stays at ERROR (section 9, question 1). Beyond section 3.3, by the owner's
decision of 2026-12-02: the warning that drops a pending result, when the
plan document is no longer of a supported family, no longer says that the
result is not recorded. It says that this coordinator will not retry it.
Commits `cc0e618`, `7ceb8c0`, `9a53755`, `b0d97e6` and `2f1729e`.

**Documentation (2026-12-03 to 2026-12-07).** The pages of section 3.4,
and two beyond its list: the glossary, and the CLI page for run-once. The
Atlas is updated in both places. Commits `d17cf65`, `385c832`, `5ce8458`
and `57bcc75`.

**Corrections to this text.** Three, none of them to the rule: two in
section 3.3 and one in section 4, dated where they stand.

**Evidence.** On PR #124, at `57bcc75`: Tests (run 48103455095, 3579
passed, against 3504 at `752def2`), Lint and Type Check (run 48103455139)
and Secrets scan (run 48103455132). On the push of the merge: Tests (run
48307433944, 3579 passed), Lint and Type Check (run 48307433940) and
Secrets scan (run 48307434057).

Outside upstream, the check passed on a pull request into `main` without
the note, then failed with it. It also failed on a temporary tag. No
upstream pull request into `dev` or `main` exercised the check.

**Not verified.**

- A run of the check for a pull request into `dev`. By the owner's
  decision of 2026-12-08 this rests on the workflow's line and on the test
  that reads it (section 7).
- "A commit of `dev` passes it in a pull request into `main`" (section 7).
  Neither branch holds the workflow yet, so such a pull request runs no
  check at all. What was shown in its place: the passing run outside
  upstream, the check's own tests, and a run by hand on a copy of the tree
  without the note.
- The docs workflow's condition in a run. None was started, as section 7
  says.
- That a merge or a tag is refused. It is not claimed.

**How things stood on 2026-12-09.**

- The check failed for this change wherever it ran, and does so until
  planning writes the next family. That is intended.
- Section 3.5 says that the workflow's own condition keeps a run started
  by hand from `dev` from publishing. `dev` had the old docs workflow,
  without the condition, so a run started by hand from `dev` could publish
  `dev`'s own pages. The condition reaches `dev` when the release branch
  is merged there. `dev` held no part of this change.
- The merge included a summary of this change in
  `tests/contract/unreleased_breaking_changes.toml`; it did not include
  the full release-note text.
