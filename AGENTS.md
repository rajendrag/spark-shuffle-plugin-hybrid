# Cloud Shuffle Plugin

- Keep this repository independently buildable. Never copy Spark internals into it.
- Keep Spark's native shuffle manager. Discuss generic read and placement contracts
  before implementation. Get explicit approval before editing Apache Spark.
- Keep filesystem paths, credentials, SDKs and storage policy out of Spark core.
- Use Scala 2.13 and target Java 17. Keep source lines within 100 characters.
- Run the narrowest relevant tests described in README.md. Keep native and
  plugin results distinct. Local filesystem tests cannot establish S3 correctness.
- Record evidence, hypotheses and unresolved questions separately in the journal.
- Preserve user changes. Ask before destructive Git operations, pushing or publishing.
- Never commit credentials, local classpaths, generated artifacts or cloud data.
