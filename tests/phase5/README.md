# Phase 5 independent test contract

The Scala suite is intentionally adversarial. It expects the entity-resolution
owner to preserve uncertainty when identity evidence is missing, type exact
identifier namespaces, propagate authoritative conflicts, enforce adjudication
limits/cache invalidations, and account for unresolved decisions without
turning them into false positives or false negatives. It also loads the
accepted Phase 4 gzip graph export and checks the frozen 60-candidate/46-pair
source contract.

The Python suite is independent of the Scala API and verifies source traces,
gzip-part digests, category counts, unordered duplicate accounting, profile-only
context, exact-index namespace conflict evidence, and absence of human labels in
candidate records.

Current implementation findings that these tests are designed to expose:

* score construction previously averaged raw `yearDistance` and could accept a
  candidate with no name or identity evidence;
* exact feature handling was not entity-type aware (`exact_doi` could accept a
  researcher, and `exact_orcid` could accept a work);
* evaluation previously counted unresolved/conflict decisions as FN/FP and
  split labels by pairs rather than connected entity components, allowing split
  leakage;
* source exact-index conflicts are represented upstream as an ORCID conflict
  between two mention references and must remain visible to resolution.
