
# End-to-end encryption for data-streaming platforms

Guillaume DUFRENE, Principal Engineer @ AXA France
- JavaZone 2025

## About

This repository contains all code and demos done in talks about this topic.  
Content also available in French in https://github.com/gdufrene/devoxx2024 

__WARNING__  
This code is provided for purely educational purposes.
It should not be considered a reliable and robust solution for production use.

## Copyright / Licence

See [LICENSE]

## Going thru exemples

Tags are placed on this repository to identify the code strictly necessary for the steps demonstrated in the demos.

### Hello Kafka

You'll find a container compose file in kafka-encryption to start a single node kafka cluster and a redpenda web console.

* tag: step1
  A spring-kafka project demonstrating basic message production and consumption.

* tag: step2
  Addition of a naive and weak encryption (AES/ECB).
  Do not use this block cipher mode with AES!

### Serializer / Deserializer

* tag: step3
  Use Json to transport structured events

* tag: step4
  Use Serializer / Deserializer to gather technical logic in one place

### Central Vault

* tag: step5
  Add a central vault (mock as a rest API), see vault-mock project
  can be run after packaging with
  `java -jar target/vault-mock-0.0.1-SNAPSHOT.jar`

### E2EE with Pulsar and a central vault

* tag: step6
  You need to starts a pulsar standalone cluster.
  Tested with v4.0.6 release.

