#!/usr/bin/env bash
# Prints a connector's config (the "config" object, ready for
# PUT /connectors/<name>/config) with its ${env:VAR} placeholders filled in
# from .env.$APP_ENV via scripts/env.sh.
#   scripts/render-config.sh wajar/outbox/configs/sink/<name>.json
#   scripts/render-config.sh --mask <file>   # passwords shown as ***
# CONNECT_SECRETS=worker keeps the *PASSWORD* placeholders as ${env:...} for
# the Connect worker to resolve. "NOTE ..." / "TODO(...)" keys are dropped.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/env.sh

MASK=false
[ "${1:-}" = "--mask" ] && { MASK=true; shift; }
f=${1:?usage: render-config.sh [--mask] <connector.json>}

jq --argjson mask "$MASK" --arg secrets "$CONNECT_SECRETS" '
  .config
  | with_entries(select(.key | (startswith("TODO(") or startswith("NOTE ")) | not))
  | with_entries(.value |= (
      if type == "string" then
        gsub("\\$\\{env:(?<v>[A-Za-z0-9_]+)\\}";
             if (.v | test("PASSWORD")) and $secrets == "worker" then "${env:" + .v + "}"
             elif (.v | test("PASSWORD")) and $mask then "***"
             elif $ENV[.v] == null or $ENV[.v] == "" then error("\(.v) is not set (see .env.example)")
             else $ENV[.v] end)
      else . end))
  # KAFKA_SASL_USER set: the connector'"'"'s own Kafka clients log in (KIP-458 overrides). Sinks also
  # consume; the SQL Server source also has its schema-history clients.
  | if ($ENV.KAFKA_SASL_USER // "") == "" then . else
      (if $secrets == "worker" then "${env:KAFKA_SASL_PASSWORD}" elif $mask then "***"
       elif ($ENV.KAFKA_SASL_PASSWORD // "") == "" then error("KAFKA_SASL_PASSWORD is not set")
       else $ENV.KAFKA_SASL_PASSWORD end) as $pw
      | {"bootstrap.servers": $ENV.CONNECT_KAFKA_BOOTSTRAP,
         "security.protocol": $ENV.KAFKA_SECURITY_PROTOCOL,
         "sasl.mechanism": "PLAIN",
         "sasl.jaas.config": ("org.apache.kafka.common.security.plain.PlainLoginModule required username=\""
                              + $ENV.KAFKA_SASL_USER + "\" password=\"" + $pw + "\";"),
         # Kafka'"'"'s own PLAIN classes: a worker on OAUTHBEARER (Confluent RBAC) would otherwise pass its
         # token login handler on, which refuses PLAIN ("Unexpected SASL mechanism: PLAIN").
         "sasl.login.class": "org.apache.kafka.common.security.authenticator.DefaultLogin",
         "sasl.login.callback.handler.class": "org.apache.kafka.common.security.authenticator.AbstractLogin$DefaultLoginCallbackHandler",
         "sasl.client.callback.handler.class": "org.apache.kafka.common.security.authenticator.SaslClientCallbackHandler"} as $client
      | (["producer.override.", "admin.override."]
         + (if has("topics") then ["consumer.override."] else [] end)
         + (if has("schema.history.internal.kafka.topic")
            then ["schema.history.internal.producer.", "schema.history.internal.consumer."] else [] end)) as $prefixes
      | . + ([$prefixes[] as $p | $client | to_entries[]
              | select(($p | startswith("schema.history.")) and .key == "bootstrap.servers" | not)
              | {key: ($p + .key), value}] | from_entries)
    end
' "$f"
