# Phase 5 source-grounded review packet

This directory contains a bounded, reproducible public-data acquisition and a
human-labeling packet for entity-resolution evaluation. It keeps source records
and provenance beside derived rows. No human decision or machine decision is
stored in annotation fields.

Run `python datasets/phase5/acquire_phase5.py` once to acquire bounded OpenAlex
and Crossref responses (maximum 200 records and 2 MiB per response); it refuses
to overwrite an existing frozen snapshot. Run
`python datasets/phase5/build_review_packet.py` to derive the historical packet. For current local review, open `datasets/phase5/phase11-safe/review.html` or `supplement-review.html`; reproduce those successors with `python datasets/phase5/phase11-safe/build_safe_packets.py` from the repository root. The successors preserve packet content and isolate saved browser state. CSV export fails closed when a cell begins with spreadsheet formula syntax or import-sensitive control characters; use JSON to preserve those annotation values exactly. Existing packet HTML files are historical and retain their earlier CSV export behavior; use JSON exports from those packets when values may be interpreted as formulas.

Source identifiers are evidence rather than labels. `human_choice`,
`human_rationale`, and `annotation_status` remain blank until human review.
