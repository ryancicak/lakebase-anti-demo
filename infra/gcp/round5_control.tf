# Pub/Sub for Round 5's control traffic: one topic and one pull subscription per runner, in place of
# the AWS root's two SQS FIFO queues and the Azure root's two session-enabled Service Bus queues. The
# runner shim's boto3 stand-in publishes to the topic and pulls from the subscription.
#
# What the other two editions' queues guarantee, in Pub/Sub's terms: ordered delivery per ordering
# key (FIFO), exactly-once delivery (a redelivered message is never a duplicate; the two work together
# on a pull subscription), a 10-minute acknowledgment deadline (the maximum; SQS's visibility timeout
# is 720 s, Service Bus's lock 5 min), a one-hour backlog (the Service Bus TTL), and no expiry: a pull
# subscription nobody reads for 31 days is deleted by default, which a standing install can't have.
# Messages persist in the region, which exactly-once delivery wants.

resource "google_pubsub_topic" "round5_control" {
  for_each = local.control_keys

  name = "${local.v7_round_resource_names["r5"]}-${each.key}"

  message_storage_policy {
    allowed_persistence_regions = [var.region]
  }

  labels = merge(local.required_labels_with_lease, {
    "anti-demo-round"  = "r5"
    "anti-demo-runner" = each.key
  })

  lifecycle {
    # The app moves the lease labels while in use; a moved lease is not drift.
    ignore_changes = [labels]
  }
}

resource "google_pubsub_subscription" "round5_control" {
  for_each = local.control_keys

  name  = "${local.v7_round_resource_names["r5"]}-${each.key}-pull"
  topic = google_pubsub_topic.round5_control[each.key].id

  ack_deadline_seconds         = 600
  message_retention_duration   = "3600s"
  retain_acked_messages        = false
  enable_message_ordering      = true
  enable_exactly_once_delivery = true

  expiration_policy {
    ttl = "" # never expires
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  labels = merge(local.required_labels_with_lease, {
    "anti-demo-round"  = "r5"
    "anti-demo-runner" = each.key
  })

  lifecycle {
    ignore_changes = [labels]
  }
}
