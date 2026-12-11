# TechnologicalDeer handoff: R1-rest modifiers and histogram/annotation rows

Status: done (documentation only).

Files touched:
- compat/research/prom-semantics.md (appended section "Modifiers and selector syntax")

Commands run: read-only greps and sed over /tmp/prom (docs/querying/*.md, docs/feature_flags.md, promql/engine.go, promql/parser/*.go, util/annotations/annotations.go). No builds, no tests.

Open items:
- Octal literal form is listed as undocumented; confirm against lex.go lexNumber if the spec matters.
- `range`/`step`/`min_of`/`max_of` are marked experimental in functions.go but their duration-expression gate was not traced in the parser; the table says so.
- Histogram trim operators have no parser gate found; treated as stable. Octal literal form was dropped from the table because the docs do not list it and was not verified.
- prom-inventory.json not edited; histogram and annotation data lives only in the markdown.
