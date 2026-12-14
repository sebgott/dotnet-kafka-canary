Similarly to the kafka canary which is already in this repo, I want to add an MQTT canary. You should be able to enable or disable any of the canaries with an env variable in the deployment.
The MQTT canary should primarily be made for connecting with HiveMQ in this repo /Users/sebastian.gottling/Documents/GitHub-BN/ot/k8s/k8s-confluent-platform. The MQTT canary should have the same
adjustment possibilities as the Kafka canary like message produce interval for example. MQTT canary should aslo emit metrics and get a grafana dashboard created for it. MQTT canary should be in this same
project.