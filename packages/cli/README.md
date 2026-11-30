# BEAM CLI

Command line tools for BEAM transfers.

```bash
npx @beam-network/cli --help
npx -p @beam-network/cli beam-send create \
  --source '{"type":"http","url":"https://downloads.example.com/report.parquet"}' \
  --destination '{"type":"http","url":"https://storage.example.com/ingest/report.parquet"}' \
  --total-size 104857600 \
  --wait
```

## Storage Credentials

Source and destination credentials must not be restricted to specific IP addresses or networks.

## Refusals And Warnings

A credit, billing, key or permission refusal prints the code, with the required and available credits for `insufficient_credits`, and exits with status 1:

```text
Error: insufficient_credits: needs 3.5 credits, 1.25 available
```

Warnings such as `credits_low` print to stderr and leave the command result unchanged.

The package is configured for private npm publication with restricted access.
