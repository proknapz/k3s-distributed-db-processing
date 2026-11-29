# LLM use reflection notes

These notes summarize lessons from building and validating this project with an LLM. Personalize
them before using them in the final report.

## What helped

- Breaking the project into small milestones made it easier to review the workflow, scheduling
  manifests, experiment scripts, and live cluster separately.
- Supplying concrete constraints improved the changes. Examples included keeping the PostgreSQL
  local-path PVC, using the two remote worker machines, and using a separate database for measured
  runs.
- Checking the live cluster after manifest changes caught differences between the repository and
  the running cluster, including a legacy immutable StatefulSet selector and a second database
  used for the demo.
- Asking for the exact commands and expected outputs made setup and troubleshooting more repeatable.

## What would improve future LLM work

- Provide the repository requirements and acceptance criteria at the start, including which
  results and deliverables count as complete.
- Share environment details early: operating system, WSL distribution, Kubernetes context,
  reachable nodes, image architecture, and the exact database/PVC that must be preserved.
- Ask the LLM to distinguish source manifests from live cluster state and to identify data-loss or
  node-configuration effects before running deployment commands.
- Require repeatable measurements with fixed seeds, dataset sizes, chunk sizes, node sets, and
  multiple runs; record the exact image SHA and cluster configuration alongside the results.
- Review generated code and conclusions against command output. An LLM can reason from stale
  context, so live state and measured evidence should decide whether a change worked.

## Limitations to mention

- The LLM can modify source and deployment files, but it cannot know personal learning outcomes or
  reliably infer what the student personally found useful. Add that experience in the final report.
- Cluster behavior depends on node availability, network latency, database locality, and resource
  contention. Results from one home cluster should not be presented as universal scheduling
  conclusions.
