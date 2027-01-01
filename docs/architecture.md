# Global Partners architecture

```mermaid
flowchart LR
  A[SQL Server on RDS] --> B[Glue Bronze]
  B --> C[S3 Bronze Delta]
  C --> D[Glue Silver]
  D --> E[S3 Silver Delta]
  E --> F[Glue Gold]
  F --> G[S3 Gold Delta]
  G --> H[Redshift Serverless]
  H --> I[Streamlit]
  J[Glue Workflow] --> B
  B -. failure .-> K[EventBridge]
  D -. failure .-> K
  F -. failure .-> K
  K --> L[SNS email]
```

The source lacks a reliable last-modified timestamp. Bronze extracts full snapshots, retains raw copies and merges changed rows using keys and hashes. Silver cleans, checks and merges data. Gold recomputes affected business results conservatively from all Silver data and persists changes via Delta MERGE. Redshift loads a complete staging snapshot and merges changed rows only; transactional publication records batch ID and as-of date. These are incremental writes, not source CDC.
