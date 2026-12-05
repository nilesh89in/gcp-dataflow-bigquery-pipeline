# Project agent guidance

This is a new project under requirements discovery. Do not create a project
plan until the user says the project is ready for planning.

- Read [Module-overview.md](./Module-overview.md), the transaction schema, and
  the sample transaction before proposing or implementing transaction logic.
- Treat the supplied schema and sample as references, not as a complete
  contract. Ask about missing fields and ambiguous business rules.
- Suggest relevant best practices and optimal approaches, making trade-offs
  and assumptions explicit. Follow sound design principles.
- Provision GCP resources with Terraform triggered by Cloud Build. Deploy the
  service through Cloud Build only.
- Do not put this new project into an existing unrelated repository or create
  its repository without the user's direction.
- Keep project documentation and AI guidance accurate as requirements evolve.
- Protect transaction data and credentials; do not include sensitive payloads
  or secrets in logs or documentation.
