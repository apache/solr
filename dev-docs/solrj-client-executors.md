# HttpJdkSolrClient Executors: Test Findings

🤖 AI-written (Claude Code), from the reports of the tests described below.

`HttpJdkSolrClient` uses two executors:

- `withExecutor` runs the JDK `HttpClient`'s own work, which includes reading request bodies.
- `withRequestBodyExecutor` (SOLR-18794) runs the tasks that write streamed request bodies, such as
  the documents of an update.

The tests run every combination of three choices for each: not set (the client's own pool), a cached
pool of daemon platform threads, and a new virtual thread per task.

## Summary

- **Virtual threads in `withExecutor` can silently lose documents** mostly when the server
  stops reading for a while. Every update still reports success. The bug predates SOLR-18794.
- Virtual threads in `withRequestBodyExecutor` alone lost nothing.
- Virtual threads in either executor made large or concurrent updates slower in this setup, and
  made no clear difference to single-document updates or queries.
- Without `close()`, the JVM stays up for 60 s after `main` returns unless both executors are
  supplied with daemon or virtual threads.

## Lost documents

40 concurrent updates of 2,000 documents each (80,000 in total), with the Solr container paused for
3 s after a quarter of the documents had been written:

| `withExecutor` | `withRequestBodyExecutor` | Arrived, run 1 | Arrived, run 2 | Arrived, run 3 |
|---|---|---|---|---|
| virtual | not set | 76,375 | 75,805 | 76,954 |
| virtual | platform | 75,856 | 75,828 | 76,302 |
| virtual | virtual | 75,417 | 75,823 | 76,894 |
| not set or platform | any | 80,000 | 80,000 | 80,000 |

It can also happen without a pause: in run 3, 478,078 of 480,000 documents arrived with virtual
threads for both. The other combinations lost nothing without the pause.

### Cause

The body goes from the writing task to the `HttpClient` through a `PipedOutputStream` and
`PipedInputStream`:

1. `PipedInputStream` remembers the last thread that read from it. A per-task virtual thread ends
   once its read is done.
2. If the server stops reading, the pipe fills up. The writer waits for space, sees that the last
   reader is no longer alive, and gets `IOException: Read end dead`.
3. `HttpJdkSolrClient.PreparedRequest` logs that as `Cannot write Content Stream` and closes the
   pipe, which the `HttpClient` takes for the normal end of the body.
4. Solr indexes the documents it received, and the update returns normally.

So there are two problems: the pipe's check on the reader thread, and the write error that never
reaches the caller. Fixing only the first would leave other write errors hidden.

### Until it is fixed

Don't pass a per-task virtual thread executor to `withExecutor` for a client that sends updates.
[SOLR-18312](https://issues.apache.org/jira/browse/SOLR-18312) suggests exactly that as a workaround
for its thread starvation, so existing code may use it.

## Timing

Median times from run 2. Runs 1 and 3 showed the same pattern; in run 3 the differences were smaller.

| `withExecutor` | `withRequestBodyExecutor` | 1 update of 5,000 docs | 40 updates of 2,000 docs at once |
|---|---|---|---|
| not set | not set | 135.5 ms | 2,188.5 ms |
| not set | platform | 131.0 ms | 2,204.1 ms |
| not set | virtual | 201.0 ms | 3,161.9 ms |
| platform | not set | 132.6 ms | 2,211.8 ms |
| platform | platform | 130.9 ms | 2,167.0 ms |
| platform | virtual | 190.1 ms | 3,221.8 ms |
| virtual | not set | 130.9 ms | 3,248.5 ms |
| virtual | platform | 130.0 ms | 3,219.7 ms |
| virtual | virtual | 186.9 ms | 3,847.2 ms |

Single-document updates and queries had medians of 0.5 to 1.7 ms in every combination.

The cause of the slowdown has not been investigated.

## JVM exit without `close()`

| Executors supplied | JVM exits after |
|---|---|
| neither, or only one | 60.0 s |
| both | 0.3 s |

The client's own pools use non-daemon threads with a 60 s keep-alive.

## Limits of these results

- They come from three runs on one developer machine: a Mac with an arm64 Docker VM, and one Solr
  node with a 1 GB heap. The client ran on GraalVM CE 25.0.2 in runs 1 and 2, and on Java 21.0.5 in
  run 3. Treat the times as relative.
- Each document has a body of about 1 KB. Other sizes, networks and JDKs were not tried.
- The loss depends on timing, so the counts vary, and a run without loss doesn't prove it is gone.

## Running the tests

Docker is required. The task builds the image from the working tree and prints the reports, which it
also writes to `solr/docker/build/solrj-executors/`.

```bash
./gradlew :solr:docker:dockerSolrJExecutorsTest -Ptests.docker=true
```

- `HttpJdkSolrClientExecutorsTest` checks document counts and reports times. Times are never asserted.
- `HttpJdkSolrClientVirtualExecutorTest` does the same with virtual threads in `withExecutor`. It is
  marked `@AwaitsFix` because of the lost documents; add `-Ptests.awaitsfix=true` to run it.
- `HttpJdkSolrClientJvmExitTest` measures how long child JVMs take to exit.
