# Cloud Pub/Sub Load Test Framework

## Introduction
The goal of the framework is to create and extensible platform that can be used to compare different client implementations for Cloud Pub/Sub against each other and other messaging services such as Kafka. This includes different language implementations as well as different APIs, therefore the flexibility and extensibility of the framework is critical.

## Components
### Driver
The main runner of the load test framework is the Driver. It is run on the user’s local machine and configures the environment that will run the load test. We currently support Compute Engine and Borg. The Driver is responsible for bringing up the jobs, and for performing health checks and basic statistic aggregation from the Clients. In the case of load tests, where we want to run multiple tests until we hit some threshold, the Driver is responsible for reading metrics from Stackdriver. The Driver communicates via gRPC with the Clients.
Client
Each virtual machine runs a single Client. The Client runs a gRPC server that accepts Start and Check RPCs from the Driver. The Client is responsible for exporting statistics to Stackdriver, and controlling the number of concurrent requests and the QPS. The load test client receives a Start RPC from the Driver, after which it waits until the specified Start time. It then responds to Check RPCs with responses that signal that the Client is healthy, along with providing the latency distributions and signal the Client has finished. Each action is performed by running a Task.
### Task
For Java clients, the Tasks implement Runnable and are called on each action. Each has a constructor that takes a StartRequest, and each overrides run to perform their action (publishing a message, subscribing). Each is also responsible for the timing and reporting of it’s latencies to the Client. For clients of different languages, the Adapter Task instead communicates via gRPC to a worker, and proxies this latency information up to its Worker.
### Worker
The worker is responsible for running a gRPC server that implements Start and Execute. Start is received from the Adapter Task, which proxies the Start Request for initialization. The ExecuteRequest tells the Worker to run an action a single time, and then responds with the latencies it took to run the action. (The Worker returns multiple latencies because a single Pull request will contain multiple and potentially different end to end latency measurements.)


### Protocol
```protocol
service Loadtest {
  // Starts a load test
  rpc Start(StartRequest) returns (StartResponse);

  // Checks the status of a load test
  rpc Check(CheckRequest) returns (CheckResponse);
}

service LoadtestWorker {
  // Starts a worker
  rpc Start (StartRequest) returns (StartResponse);

  // Executes a command on the worker, returning the latencies of the operations.
  // Since some commands consist of multiple operations (i.e. pulls contain many 
  // received messages with different end to end latencies) a single command can 
  // have multiple latencies returned.
  rpc Execute (ExecuteRequest) returns (ExecuteResponse);
}

message StartRequest {
  // The GCP project. This must be set even for Kafka, as we use it to export 
  // metrics.
  string project = 1;

  // The Pub/Sub or Kafka topic name.
  string topic = 2;

  // The number of requests that can be made, each second, per client.
  int32 request_rate = 3;

  // The size of each user message to publish
  int32 message_size = 4;

  // The maximum outstanding requests, per client.
  int32 max_outstanding_requests = 5;

  // The time at which the load test should start. If this is less than the current 
  // time, we start immediately.
  google.protobuf.Timestamp start_time = 6;

  oneof stop_conditions {
    // The duration the load test should run for.
    google.protobuf.Duration test_duration = 7;

    // The number of messages to publish or expect to receive.
    int32 number_of_messages = 8;
  }

  oneof options {
    PubsubOptions pubsub_options = 9;
    KafkaOptions kafka_options = 10;
  }

  // The number of user messages of size message_size to batch together in each 
  // publish
  int32 publish_batch_size = 11;
}

message StartResponse {
}

message PubsubOptions {
  // The Cloud Pub/Sub subscription name
  string subscription = 1;

  // The maximum number of messages to pull which each request.
  int32 max_messages_per_pull = 2;
}

message KafkaOptions {
  // The network address of the Kafka broker.
  string broker = 1;

  // The length of time to poll for.
  int32 poll_length = 2;
}

message CheckRequest {
}

message CheckResponse {
  // Histogram of latencies, each one a delta from the previous CheckResponse sent.
  repeated int64 bucket_values = 1;

  // The duration from the start of the loadtest to its completion or now if 
  // is_finished is false.
  google.protobuf.Duration running_duration = 2;

  // True if the load test has finished running.
  bool is_finished = 3;
}

message ExecuteRequest {
}

message ExecuteResponse {
  // Latencies of the completed operations
  repeated int64 latencies = 1;
}
```

Usage
Installation is completed using Maven.  The only steps required prior to installation is the creation of a service account, which is detailed in the README. We provide numerous command line options, which are documented below.

`--project`
The Google Cloud Platform project name. This must be provided, since even if only using a Kafka client, we export metrics to Stackdriver and potentially set up our instances using Google Compute Engine, both require a Google Cloud Platform project.

`--<client_type>_count`
Each client type has a separate flag, the count determines how many of that type to start. By default a single Cloud Pub/Sub publisher and subscriber using the gcloud library are started.

`--broker`
The network address of the Kafka broker. Since Kafka brokers have many configuration options, we leave the setting up of the broker to the user. This can be provided to test your Kafka configuration against Cloud Pub/Sub. This is required when settings kafka_publisher_count or kafka_subscriber_count.

`--message_size`
The size of each user message. The size of each user message times the number of messages in each batch must not be larger than 10 MB for most client types, since this is the limitation set by the Cloud Pub/Sub API.

`--publish_batch_size`
The number of user messages to put in each batch message.

`--cps_max_messages_per_pull`
This sets the maximum number of messages you would like to receive in each Pull Request. This flag only has meaning when using a (non-streaming) Cloud Pub/Sub client.

`--kafka_poll_duration`
The length of time to poll for messages when using a Kafka subscriber. This is the Kafka equivalent of cps_max_messages_per_pull.

`--cps_subscription_fanout`
The number of subscriptions to fan out messages to.  The number of Cloud Pub/Sub subscribers set should be a multiple of this flag, which defaults to 1. When set, each of the subscriptions will have the total number of Cloud Pub/Sub subscribers divided by this flag subscribers.

`--request_rate`
The maximum QPS to allow on each Client.

`--max_outstanding_requests`
The maximum number of outstanding requests to allow on each Client.

`--burn_in_duration`
The duration to allow for burn in time. During this interval, we will report metrics to Stackdriver but they will not be aggregated in the Driver. This is done in order to allow Cloud Pub/Sub to tune the topic, which will allow a test that yields more consistent results. This defaults to 2 minutes.

`--loadtest_duration`
The duration the load test should run. This is overridden by number_of_messages, which sets the number of messages to expect to publish and receive.

`--number_of_messages`
The number of messages to publish and to expect to receive. If this number is set, the test will run until this number of messages has been received. This flag overrides loadtest_seconds.

`--max_publish_latency_test`
In this test we will continuously run load tests with increasing request rates until we hit max_publish_latency_millis. You must only provide a single type of publisher to use this test. This uses the latency specified by max_publish_latency_percentile as the bound to check.

`--max_subscriber_throughput_test`
This test will continuously run load tests with greater publish request rate until the subscriber can no longer keep up, and will let you know the maximum throughput per subscribing client.

`--zone`
This controls the zone in Google Compute Engine.