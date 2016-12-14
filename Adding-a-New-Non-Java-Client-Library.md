You can see an example of this with the [CPS_GCLOUD_PYTHON_PUBLISHER](https://github.com/GoogleCloudPlatform/pubsub/blob/master/load-test-framework/python_src/clients/cps_publisher_task.py).

The main idea is that you must create binary that starts a gRPC Server that implements LoadtestWorker. It should default to port 6000, but take a command line argument of `--worker_port` to override this, listening only on localhost.

On Start, it should use the StartRequest to initialize itself, and on Execute, should publish batchSize messages or make one Pull request for cpsMaxMessagesPerPull messages, and then populate the CheckResponse with the results of the operation.

For a Publisher it should be a latency value for each user message, that is `[latency] * batchSize` in Python.

For a Subscriber, it should be a latency per user message received, and CheckResponse must also be populated with the identifiers received. These should be parallel arrays, meaning `identifiers[i]` should be the same message that `latencies[i]` was recorded from.