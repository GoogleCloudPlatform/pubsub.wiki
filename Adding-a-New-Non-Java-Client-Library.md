There are four main steps here:

1. Write a Task that exercises the publish/subscribe path
1. Add the Task to the main Framework
1. Write a startup script to run your Task on GCE
1. Add your Task to be packaged in run.py

We will assume that you have taken care of the first step, and cover the three remaining steps in detail below.

## Writing the Task

You can see an example of this with the [CPS_GCLOUD_PYTHON_PUBLISHER](https://github.com/GoogleCloudPlatform/pubsub/blob/master/load-test-framework/python_src/clients/cps_publisher_task.py).

The main idea is that you must create binary that starts a gRPC Server that implements LoadtestWorker. It should default to port 6000, but take a command line argument of `--worker_port` to override this, listening only on localhost. Your Task should be added to `load-test-framework/<lang>_src/clients`.

On Start, it should use the StartRequest to initialize itself, and on Execute, should publish batchSize messages or make one Pull request for cpsMaxMessagesPerPull messages, and then populate the CheckResponse with the results of the operation.

For a Publisher it should be a latency value for each user message, that is `[latency] * batchSize` in Python.

For a Subscriber, it should be a latency per user message received, and CheckResponse must also be populated with the identifiers received. These should be parallel arrays, meaning `identifiers[i]` should be the same message that `latencies[i]` was recorded from.

## Adding the Task to the Framework

There are a couple places you will now need to update in the load test framework. First you should add new command line flags to the [Driver](https://github.com/GoogleCloudPlatform/pubsub/blob/master/load-test-framework/src/main/java/com/google/pubsub/flic/Driver.java). The flag should be named `--cps_<client_library_name>_<language>_<publisher/subscriber>_count`.

In the `run` method of Driver, you will need to add a clause near the others to add your type to the Map, something like below except with `Gcloud` and `Java` replaced with the name and language of your client library:
```java
if (cpsGcloudJavaPublisherCount > 0) {
  clientParamsMap.put(
      new ClientParams(ClientType.CPS_GCLOUD_JAVA_PUBLISHER, null), cpsGcloudJavaPublisherCount);
}
```

You will now need to add it to the enum in [Client](https://github.com/GoogleCloudPlatform/pubsub/blob/master/load-test-framework/src/main/java/com/google/pubsub/flic/controllers/Client.java). This enum is called `ClientType`. You will also need to add cases for it in `isPublisher` and `isCpsPublisher` appropriately. You will also need to add a case to `getSubscriberType` that returns the type of the subscriber you would like to receive messages that your task publishes, or add it as a result to a publisher so you can subscribe to messages.

Last you will need to add it to the spreadsheet output in [SheetsService](https://github.com/GoogleCloudPlatform/pubsub/blob/master/load-test-framework/src/main/java/com/google/pubsub/flic/output/SheetsService.java) and increment `cpsPublisherCount`, `cpsSubscriberCount`, `kafkaPublisherCount`, or `kafkaSubscriberCount` accordingly.

## Adding a Startup Script

You must also create a startup script. You can see an example [here](https://github.com/GoogleCloudPlatform/pubsub/blob/master/load-test-framework/src/main/resources/gce/cps-gcloud-python-publisher_startup_script.sh). Mainly you will need to install and prerequisites and your client library worker, and start it before starting the Driver.

## Packaging it in [run.py](https://github.com/GoogleCloudPlatform/pubsub/blob/master/load-test-framework/run.py)

You must also add a clause in the main method that zips non-Java files so they can be installed in GCE. An example change is below:
```bash
  if not os.path.isfile('./target/classes/gce/cps.zip'):
    subprocess.call([
        'zip', './target/classes/gce/cps.zip',
        './python_src/clients/cps_publisher_task.py',
        './python_src/clients/loadtest_pb2.py',
        './python_src/clients/requirements.txt'
        './<my_client_library>/some/file.cc'
    ])
```
