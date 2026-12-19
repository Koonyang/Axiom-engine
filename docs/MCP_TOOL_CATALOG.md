# MCP Tool Catalog

This page records the 19 tools exposed by the deployed Axiom Engine MCP server.

| Tool | Purpose |
|---|---|
| `calculate` | Basic arithmetic: add, subtract, multiply, divide, power, and modulo. |
| `matrix_operation` | Matrix multiplication (up to 128 × 128). |
| `upload_dataset` | Upload a CSV dataset into the input dataset store. |\n| `import_dataset_from_url` | Download a public CSV directly from a GitHub Raw URL into the input dataset store. |
| `delete_dataset` | Delete an input dataset. |
| `analyze_dataset` | Summarize numeric CSV columns and write a summary CSV. |
| `filter_dataset` | Filter CSV rows using up to 20 AND/OR conditions; omit preview or return a compact CSV summary. |
| `group_dataset` | Group rows and calculate count, sum, mean, min, and max aggregations. |
| `sort_dataset` | Sort CSV rows by a selected column, including external merge sort for larger files. |
| `read_dataset_chunk` | Read a bounded page of rows from an input or output CSV. |
| `transform_file` | Select, drop, and rename CSV columns into a new output file. |
| `add_column_dataset` | Add a derived numeric column using a constant arithmetic operation. |
| `benchmark_dataset` | Generate server-side synthetic CSV data and benchmark processing operations. |
| `submit_batch` | Submit a supported operation for asynchronous background execution. |
| `get_task_status` | Check the status of an asynchronous task. |
| `get_task_result` | Retrieve an asynchronous task result; repeatable until acknowledged or expired. |
| `acknowledge_task` | Confirm result retrieval and remove the completed task record. |
| `cancel_task` | Request cancellation of a running asynchronous task. |
| `execute_code` | Execute Java in an isolated Sandbox Worker; disabled in the Render Free deployment. |

## Deployment notes

- The deployed MCP server uses the official MCP Java SDK over Streamable HTTP.
- CSV input and output files can be persisted through the configured S3-compatible object store.
- Async task records and MCP HTTP sessions remain in-memory and are not durable across server restarts.
- Tool schemas are provided by the MCP server at runtime; clients should refresh their tool list after reconnecting or upgrading.
