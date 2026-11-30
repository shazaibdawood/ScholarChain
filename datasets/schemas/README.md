# Dataset schema and lineage notes

The four sources remain source-native metadata until Hadoop. Every promoted sample has a sidecar containing a UUID run ID, retrieval timestamp, exact source URI, response headers where relevant, schema version, raw-response SHA-256, output SHA-256, observed byte and record counts, and transformation lineage.

* **DBLP:** the bounded gzip prefix preserves publication XML and ordered authors. A source DOCTYPE is removed without resolution; entity declarations and malformed/incomplete records are rejected.
* **OpenAlex:** the selected JSON projection preserves OpenAlex work, author, topic, institution and location identifiers; abstracts and contact data are not requested.
* **ORCID:** the public person endpoint is projected to public fields only. Email, addresses, private/contact and linked-content fields are excluded. API terms are not treated as annual-file CC0 terms; a demonstration identifier must be labeled source-provided and non-representative.
* **Crossref:** DOI, title, ordered author, ORCID/ROR and publication-date metadata are retained where supplied. Abstract fields are recursively excluded because publisher rights differ.

Source identifiers are never manufactured. A name is not a researcher identity. Synthetic fixtures are separately labeled and never satisfy the release gate.
