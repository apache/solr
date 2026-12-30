# HttpJdkSolrClient Executors: Test Findings

🤖 AI-written (Claude Code), from the reports of the tests described below.

`HttpJdkSolrClient` uses two executors:

- `withExecutor` runs the JDK `HttpClient`'s own work, which includes reading request bodies.
- `withRequestBodyExecutor` (SOLR-18794) runs the tasks that write streamed request bodies, such as
  the documents of an update.

The tests run every combination of three choices for each: not set (the client's own pool), a cached
pool of daemon platform threads, and a new virtual thread per task.

## Summary

- Every combination delivered every document, also when the server stopped reading for a while.
- The choice of executors made no clear difference to the times.
- Without `close()`, the JVM stays up for 60 s after `main` returns unless both executors are
  supplied with daemon or virtual threads.

## Why not PipedInputStream

The body goes from the writing task to the `HttpClient` through `RequestBodyPipe`. It used to go
through a `PipedOutputStream` and `PipedInputStream`, which lost documents without an error:

1. `PipedInputStream` remembers the last thread that read from it. A per-task virtual thread ends
   once its read is done.
2. If the pipe stayed full, the writer saw that the last reader was no longer alive, and got
   `IOException: Read end dead`.
3. The client logged that and closed the pipe, which the `HttpClient` took for the normal end of the
   body.
4. Solr indexed the documents it received, and the update returned normally.

`RequestBodyPipe` doesn't look at threads, reports a failure to write as a failure to read, and
doesn't wait past the request's timeout.

Documents that arrived, with virtual threads in `withExecutor`:

| `withRequestBodyExecutor` | Operation | `PipedInputStream` | `RequestBodyPipe`, three runs |
|---|---|---|---|
| not set | 40 updates, 3 s server pause | 76,954 of 80,000 | all |
| platform | 40 updates, 3 s server pause | 76,302 of 80,000 | all |
| virtual | 40 updates, 3 s server pause | 76,894 of 80,000 | all |
| virtual | 40 updates, 6 times, no pause | 478,078 of 480,000 | all |

## Timing

Range of the median times over the nine combinations:

| Operation | `PipedInputStream` | `RequestBodyPipe`, three runs |
|---|---|---|
| 1 update of 5,000 docs | 138 to 158 ms | 102 to 119 ms |
| 40 updates of 2,000 docs at once | 2,245 to 2,752 ms | 725 to 920 ms |

## JVM exit without `close()`

| Executors supplied | JVM exits after |
|---|---|
| neither, or only one | 60.0 s |
| both | 0.4 s |

The client's own pools use non-daemon threads with a 60 s keep-alive.

## Limits of these results

- They come from one developer machine: a Mac with an arm64 Docker VM, a client on Java 21.0.5, and
  one Solr node with a 1 GB heap. Treat the times as relative.
- Each document has a body of about 1 KB. Other sizes, networks and JDKs were not tried.
- The loss with `PipedInputStream` depended on timing, so the counts vary. `RequestBodyPipeTest`
  covers its cause without depending on it.

## Running the tests

Docker is required. The task builds the image from the working tree and prints both reports, which it
also writes to `solr/docker/build/solrj-executors/`.

```bash
./gradlew :solr:docker:dockerSolrJExecutorsTest -Ptests.docker=true
```

- `HttpJdkSolrClientExecutorsTest` checks document counts and reports times. Times are never asserted.
- `HttpJdkSolrClientJvmExitTest` measures how long child JVMs take to exit.
